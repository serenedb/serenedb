////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/functional/function_ref.h>
#include <simdjson.h>

#include <array>
#include <deque>
#include <iresearch/function/table_function.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/shared.hpp>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "connector/functions/es_bulk.hpp"
#include "connector/functions/es_date.hpp"
#include "connector/functions/es_mapping.hpp"
#include "server/utils/simdjson_sink.hpp"

namespace sdb::connector {

struct EsFieldOptions;

struct EsFieldTarget {
  size_t column;
  // Null for a field without any, which a write then pays nothing for.
  EsFieldOptions* options = nullptr;
};

using EsFieldColumns = irs::containers::FlatHashMap<std::string, EsFieldTarget>;
using EsFieldOrder = std::array<const EsFieldColumns::value_type*, 16>;

// What the mapping of a field changes about writing it.
struct EsFieldOptions {
  std::optional<EsFieldRule> rule;
  std::optional<duckdb::Value> null_value;
  bool coerce = true;
  bool ignore_malformed = false;
  std::vector<std::string> copy_to;
  // The fields of `copy_to`, those that aren't mapped by name.
  std::vector<const EsFieldColumns::value_type*> targets;
  std::vector<std::string> unmapped_targets;
  // Whether another field copies into this one.
  bool copied_to = false;

  bool Is(EsFieldRule::Kind kind) const { return rule && rule->kind == kind; }

  // nullopt = none. `parameter` returns a parameter of the field, `settings`
  // are the tags of the index.
  static std::optional<EsFieldOptions> Read(
    std::string_view es_type, const duckdb::LogicalType& type,
    const catalog::Tags* settings,
    absl::FunctionRef<std::string_view(std::string_view)> parameter);
};

struct EsWriteBindData final : duckdb::TableFunctionData {
  std::string index;
  std::string id;
  std::optional<duckdb::Value> sql_body;
  EsDynamic dynamic = EsDynamic::False;
  const EsBulkInput* group = nullptr;
  EsFieldColumns field_columns;
  std::deque<EsFieldOptions> field_options;
  irs::containers::FlatHashSet<std::string> disabled_fields;
  irs::containers::FlatHashMap<std::string, std::string> aliases;
  size_t id_column = 0;
  size_t source_column = 0;
  bool has_vectors = false;
  // Where the names of the fields go whose value was skipped.
  std::optional<size_t> ignored_column;

  const duckdb::Value& SetSqlBody(duckdb::Value body) {
    if (dynamic == EsDynamic::True) {
      dynamic = EsDynamic::False;
    }
    return sql_body.emplace(std::move(body));
  }
};

inline void ValidateEsDocId(std::string_view id) {
  if (id.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("if _id is specified it must not be empty"));
  }
  if (id.size() > 512) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_EXCEPTION),
                    ERR_MSG("id [", id,
                            "] is too long, must be no longer "
                            "than 512 bytes but was: ",
                            id.size()));
  }
}

inline bool IsJsonNull(simdjson::ondemand::value& value) {
  bool null = false;
  return value.is_null().get(null) == simdjson::SUCCESS && null;
}

[[noreturn]] IRS_NO_INLINE void ThrowDuplicateField(std::string_view field);
[[noreturn]] IRS_NO_INLINE void RefuseEsStrict(std::string_view field);
[[noreturn]] IRS_NO_INLINE void ThrowMalformedDocument(std::string_view index);

// A document field, read exactly once. An ondemand value cannot be re-read:
// every get_string() unescapes into the parser's string buffer again, so
// asking twice walks it off the end.
struct EsFieldValue {
  simdjson::ondemand::json_type type{};
  // Set when type is string; the only unescape of this value.
  std::string_view text;
};

EsFieldValue ReadEsField(simdjson::ondemand::value& value,
                         std::string_view index, std::string_view field);

enum class EsWritten : uint8_t {
  // Elasticsearch treats an empty string as null for numbers.
  Null,
  Value,
  // The value doesn't fit the field, which skips such values.
  Ignored,
};

EsWritten WriteEsField(duckdb::Vector& vec, duckdb::idx_t row,
                       simdjson::ondemand::value value,
                       const EsFieldValue& read, std::string_view index,
                       std::string_view field, const EsFieldOptions* options);

std::string_view EsUpsertSource(std::string_view index, std::string_view source,
                                const char* limit);

std::unique_ptr<EsWriteBindData> BindEsWriteTarget(
  duckdb::ClientContext& context, duckdb::optional_ptr<duckdb::Binder> binder,
  std::string index, std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names);

std::unique_ptr<EsWriteBindData> BindEsWriteTarget(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names);

const EsBulkInput& EsRequest(duckdb::ClientContext& context,
                             const EsWriteBindData& bind,
                             std::string_view function);

void WriteEsDocRow(const EsWriteBindData& bind, EsFieldOrder& fields,
                   simdjson::ondemand::document& doc, std::string_view id,
                   std::string_view source, duckdb::DataChunk& output,
                   duckdb::idx_t row,
                   const std::shared_ptr<const std::string>& storage = {});

struct EsRowWriter {
  utils::JsonParser json;
  EsFieldOrder fields{};

  void Write(const EsWriteBindData& bind, std::string_view id,
             std::string_view source, const char* limit,
             const std::shared_ptr<const std::string>& storage,
             duckdb::DataChunk& output, duckdb::idx_t row);
};

void FailEsDocRow(const EsWriteBindData& bind, EsWriteItem& item,
                  const irs::SqlException& error, duckdb::DataChunk& output,
                  duckdb::idx_t row);

}  // namespace sdb::connector
