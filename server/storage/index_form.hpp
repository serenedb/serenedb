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

#include <absl/algorithm/container.h>

#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/index/column_info.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/search/scorers/options.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/compression/type.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/geo/geo_options.hpp"
#include "iresearch/utils/serializer/serde.hpp"
#include "server/catalog/tokenizer/config.hpp"
#include "server/catalog/tokenizer/features.hpp"
#include "server/catalog/tokenizer/pool.hpp"

namespace sdb::search {

enum class PkColumnKind : uint8_t {
  None = 0,
  Has = 1,
  Unable = 2,
};

struct FormKey {
  irs::field_id field = irs::field_limits::invalid();
  irs::field_id column = irs::field_limits::invalid();
  duckdb::LogicalType type;
  std::string expression;
};

struct FormField {
  bool HasTextDictionary() const noexcept {
    return static_cast<bool>(tokenizer);
  }
  bool IsTermDict() const noexcept {
    return !column_options.ann_info && term_dictionary;
  }
  bool IsStored() const noexcept { return store_values; }
  bool IsTokenized() const noexcept { return !IsStored() || IsTermDict(); }

  irs::field_id synthetic_column = irs::field_limits::invalid();
  Features features;
  bool store_values = false;
  bool term_dictionary = false;
  irs::utils::Deleted<bool> whole_value;
  bool is_keyword = false;
  irs::ColumnOptions column_options;
  std::shared_ptr<irs::analysis::BoundTokenizerOptions> tokenizer;
  irs::geo::GeoOptions geo;
};

struct UniqueForm {
  irs::field_id field = irs::field_limits::invalid();
  std::vector<irs::field_id> columns;
  std::vector<std::string> expressions;
  std::vector<std::string> predicate;
  std::vector<irs::field_id> predicate_columns;
};

struct IndexForm {
  std::vector<FormKey> keys;
  irs::containers::NodeHashMap<irs::field_id, FormField> fields;
  std::optional<irs::ScorerOptions> top_k_scorer;
  PkColumnKind pk = PkColumnKind::Has;
  std::optional<UniqueForm> unique;
  uint64_t query_number = 0;
  duckdb::LogicalType remote_key;
};

struct ConstraintKey {
  bool HoldsOneColumn() const noexcept {
    return columns.size() == 1 && predicate.empty() &&
           (expressions.empty() || expressions.front().empty());
  }
  bool Reads(irs::field_id column) const noexcept {
    return absl::c_linear_search(columns, column) ||
           absl::c_linear_search(predicate_columns, column);
  }
  const duckdb::LogicalType& TypeOfColumn(
    const duckdb::LogicalType& own) const noexcept {
    SDB_ASSERT(HoldsOneColumn());
    return types.empty() ? own : types.front();
  }

  irs::field_id field = irs::field_limits::invalid();
  std::vector<irs::field_id> columns;
  std::vector<duckdb::LogicalType> types;
  std::vector<std::string> expressions;
  std::vector<std::string> predicate;
  std::vector<irs::field_id> predicate_columns;
};

struct DeclaredCodec {
  duckdb::CompressionType type = duckdb::CompressionType::COMPRESSION_AUTO;
  uint8_t compression_level = 0;
};

using CompressionByColumn =
  irs::containers::FlatHashMap<irs::field_id, DeclaredCodec>;

struct FieldLookup {
  irs::field_id entry_field_id = irs::field_limits::invalid();
  const FormField* entry = nullptr;
};

struct ExpressionKeys {
  const FormKey* term = nullptr;
  const FormKey* stored = nullptr;
};

struct ColumnTokenizer {
  irs::analysis::TokenizerPool::Lease analyzer;
  irs::IndexFeatures features = irs::IndexFeatures::None;
  irs::field_id tokenizer_column = irs::field_limits::invalid();
};

class IndexConfig final : public irs::IndexFieldOptions {
 public:
  using Fields = irs::containers::NodeHashMap<irs::field_id, FormField>;

  IndexConfig(std::vector<FormKey> index_keys, Fields index_fields);

  irs::ColumnOptions GetColumnOptions(irs::field_id id) const final;
  irs::field_id GetNormColumnId(irs::field_id id) const final;
  irs::FieldKind GetFieldKind(irs::field_id id) const final;
  const irs::AnnInfo* FindAnn(irs::field_id column,
                              irs::VectorMetric metric) const noexcept;

  const FormField* FindEntry(irs::field_id field) const noexcept {
    return irs::FindIn(fields, field);
  }
  irs::field_id TermField(irs::field_id column) const noexcept;
  irs::field_id ColumnOf(irs::field_id field) const noexcept;
  const FormField* FindColumnInfo(irs::field_id column) const noexcept {
    return LookupField(TermField(column)).entry;
  }
  FieldLookup LookupField(irs::field_id field) const noexcept;
  bool IsKeywordField(irs::field_id field) const noexcept;
  duckdb::LogicalType ExpressionType(irs::field_id field) const noexcept;
  std::string_view ExpressionText(irs::field_id field) const noexcept;

  irs::field_id FindFieldIdByExpression(
    std::string_view normalized) const noexcept;
  ExpressionKeys FindExpressionKeys(std::string_view normalized) const noexcept;
  const FormKey* FindKey(irs::field_id field) const noexcept;
  bool WritesField(const FormKey& key) const noexcept {
    return FindKey(key.field) == &key;
  }
  std::string_view StoredExpression(irs::field_id field) const noexcept;
  bool StoresExpressions() const noexcept { return _stores_expressions; }
  bool StoresExpressionOf(const duckdb::LogicalType& type) const;
  bool HasExpressionKeys() const noexcept { return !_expressions.empty(); }
  bool HasTermExpressions() const noexcept { return _has_term_expressions; }
  bool ReadsColumn(irs::field_id column) const noexcept {
    return HasExpressionKeys() || FindColumnInfo(column);
  }

  ColumnTokenizer Acquire(duckdb::ClientContext& context,
                          irs::field_id field) const;
  duckdb::LogicalTypeId ResolveTermType(irs::field_id field,
                                        duckdb::LogicalTypeId values) const;

  const std::vector<FormKey> keys;
  const Fields fields;
  std::optional<irs::ScorerOptions> top_k_scorer;
  CompressionByColumn declared_compression;
  irs::containers::FlatHashSet<irs::field_id> table_columns;
  std::vector<ConstraintKey> constraint_keys;
  std::vector<std::string> expression_texts;
  // Its expressions may cast to a domain, whose checks can change without it
  bool uses_types = false;
  PkColumnKind pk = PkColumnKind::Has;

 private:
  static constexpr uint32_t kNoKey = std::numeric_limits<uint32_t>::max();

  struct ExpressionSlots {
    uint32_t first = kNoKey;
    uint32_t term = kNoKey;
    uint32_t stored = kNoKey;
  };
  struct FieldTokenizer {
    std::shared_ptr<irs::analysis::TokenizerPool> tokenizer;
    irs::IndexFeatures features = irs::IndexFeatures::None;
    irs::field_id tokenizer_column = irs::field_limits::invalid();
  };

  const FormKey* KeyAt(uint32_t key) const noexcept {
    return key == kNoKey ? nullptr : &keys[key];
  }
  ExpressionSlots SlotsOf(std::string_view normalized) const noexcept;
  const FieldTokenizer& TokenizerOf(irs::field_id field) const;

  bool _stores_expressions = false;
  bool _has_term_expressions = false;
  irs::containers::FlatHashMap<irs::field_id, uint32_t> _field_keys;
  irs::containers::FlatHashMap<irs::field_id, irs::field_id> _column_fields;
  irs::containers::FlatHashMap<std::string, ExpressionSlots> _expressions;
  irs::containers::FlatHashMap<irs::field_id, irs::field_id> _owners;
  irs::containers::FlatHashMap<irs::field_id, FieldTokenizer> _tokenizers;
};

}  // namespace sdb::search
