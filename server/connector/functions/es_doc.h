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

#include <simdjson.h>

#include <array>
#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/function/table_function.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "connector/functions/es_bulk.h"
#include "server/utils/simdjson_sink.h"

namespace sdb::connector {

using EsFieldColumns = irs::containers::FlatHashMap<std::string, size_t>;
using EsFieldOrder = std::array<const EsFieldColumns::value_type*, 16>;

struct EsWriteBindData final : duckdb::TableFunctionData {
  bool RegistersDataVersions() const final { return true; }

  std::string index;
  std::string id;
  std::optional<duckdb::Value> sql_body;
  const EsBulkInput* group = nullptr;
  EsFieldColumns field_columns;
  size_t id_column = 0;
  size_t source_column = 0;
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

struct EsDate {
  duckdb::timestamp_t first;
  duckdb::timestamp_t last;
};

std::optional<EsDate> EsDateFromEpochMs(int64_t ms);
std::optional<EsDate> EsDateFromText(std::string_view text);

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
