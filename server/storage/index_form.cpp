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

#include "server/storage/index_form.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <memory>
#include <utility>

#include "iresearch/analysis/tokenizers/keyword.hpp"
#include "iresearch/analysis/typed_tokenizer_impl.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "server/catalog/column_id.hpp"
#include "server/catalog/tokenizer/features.hpp"
#include "server/storage/curve_index.hpp"
#include "server/storage/index_terms.hpp"

namespace sdb::search {

IndexConfig::IndexConfig(std::vector<FormKey> index_keys, Fields index_fields)
  : keys{std::move(index_keys)}, fields{std::move(index_fields)} {
  const auto stored = [&](uint32_t key) {
    return FindEntry(keys[key].field)->IsStored();
  };
  for (uint32_t i = 0; i < keys.size(); ++i) {
    const auto& key = keys[i];
    _field_keys.try_emplace(key.field, i);
    if (irs::field_limits::valid(key.column)) {
      _column_fields.try_emplace(key.column, key.field);
    }
    const auto* entry = FindEntry(key.field);
    SDB_ASSERT(entry);
    if (const auto& ann = entry->column_options.ann_info) {
      SDB_ASSERT(entry->IsStored());
      auto& ids = anns[ann->column_id];
      if (!absl::c_linear_search(ids, ann->index_id)) {
        ids.push_back(ann->index_id);
      }
    }
    if (key.expression.empty()) {
      continue;
    }
    auto& slots = _expressions.try_emplace(key.expression).first->second;
    if (slots.first == kNoKey) {
      slots.first = i;
    }
    if (entry->IsStored()) {
      _stores_expressions = true;
      if (slots.stored == kNoKey) {
        slots.stored = i;
      }
    }
    if (entry->IsTermDict() &&
        (slots.term == kNoKey || (entry->IsStored() && !stored(slots.term)))) {
      _has_term_expressions = true;
      slots.term = i;
    }
  }
  for (const auto& [owner, field] : fields) {
    if (irs::field_limits::valid(field.synthetic_column)) {
      _owners.try_emplace(field.synthetic_column, owner);
    }
    FieldTokenizer resolved;
    if (field.curve_code_size) {
      resolved.curve_code_size = field.curve_code_size;
      if (curve::TermSize(field.curve_code_size) <= 2 * sizeof(uint64_t)) {
        resolved.features = irs::IndexFeatures::Ranges;
      }
    } else if (field.HasTextDictionary()) {
      resolved.tokenizer = PoolOf(*field.tokenizer);
      resolved.features = field.features.GetIndexFeatures();
      if (!field.features.HasFeatures(irs::IndexFeatures::Norm)) {
        resolved.tokenizer_column = field.synthetic_column;
      }
    }
    for (const auto id : {owner, field.synthetic_column}) {
      if (irs::field_limits::valid(id)) {
        _tokenizers.try_emplace(id, resolved);
      }
    }
  }
}

irs::ColumnOptions IndexConfig::GetColumnOptions(irs::field_id id) const {
  DeclaredCodec declared;
  if (const auto it = declared_compression.find(id);
      it != declared_compression.end()) {
    declared = it->second;
  }
  if (const auto* entry = FindEntry(id)) {
    auto options = entry->column_options;
    if (options.compression == duckdb::CompressionType::COMPRESSION_AUTO) {
      options.compression = declared.type;
      options.compression_level = declared.compression_level;
    }
    return options;
  }
  if (id > connector::kMaxRealColumnIdValue) {
    return {.skip_validity = true};
  }
  auto distinct = irs::DistinctStats::None;
  for (const auto& key : keys) {
    const auto* included = key.column == id ? FindEntry(key.field) : nullptr;
    if (!included || !included->IsStored()) {
      continue;
    }
    const auto& options = included->column_options;
    distinct = std::max(distinct, options.distinct);
    if (options.compression != duckdb::CompressionType::COMPRESSION_AUTO) {
      declared.type = options.compression;
      declared.compression_level = options.compression_level;
    }
  }
  return {
    .compression = declared.type,
    .distinct = distinct,
    .compression_level = declared.compression_level,
  };
}

irs::field_id IndexConfig::GetNormColumnId(irs::field_id id) const {
  const auto* entry = FindEntry(id);
  return entry && entry->features.HasFeatures(irs::IndexFeatures::Norm)
           ? entry->synthetic_column
           : irs::field_limits::invalid();
}

irs::FieldKind IndexConfig::GetFieldKind(irs::field_id id) const {
  if (LookupField(id).entry) {
    return irs::FieldKind::Index;
  }
  return id == connector::term_dict::kPKFieldId || table_columns.contains(id)
           ? irs::FieldKind::Column
           : irs::FieldKind::None;
}

const irs::AnnInfo* IndexConfig::FindAnn(
  irs::field_id column, irs::VectorMetric metric) const noexcept {
  for (const auto id : AnnFields(column)) {
    const auto& ann = FindEntry(id)->column_options.ann_info;
    if (ann->metric == metric) {
      return &*ann;
    }
  }
  return nullptr;
}

const FormField* IndexConfig::FindEntry(irs::field_id field) const noexcept {
  const auto it = fields.find(field);
  return it == fields.end() ? nullptr : &it->second;
}

irs::field_id IndexConfig::TermField(irs::field_id column) const noexcept {
  const auto it = _column_fields.find(column);
  return it == _column_fields.end() ? column : it->second;
}

irs::field_id IndexConfig::ColumnOf(irs::field_id field) const noexcept {
  const auto* key = FindKey(field);
  return key && irs::field_limits::valid(key->column) ? key->column : field;
}

FieldLookup IndexConfig::LookupField(irs::field_id field) const noexcept {
  if (const auto* own = FindEntry(field)) {
    return {field, own};
  }
  const auto it = _owners.find(field);
  if (it == _owners.end()) {
    return {};
  }
  return {it->second, FindEntry(it->second)};
}

bool IndexConfig::IsKeywordField(irs::field_id field) const noexcept {
  const auto lookup = LookupField(field);
  if (!lookup.entry || !lookup.entry->IsTermDict()) {
    return false;
  }
  return !lookup.entry->HasTextDictionary() || lookup.entry->is_keyword;
}

duckdb::LogicalType IndexConfig::ExpressionType(
  irs::field_id field) const noexcept {
  const auto* key = FindKey(field);
  return key && !key->expression.empty() ? key->type
                                         : duckdb::LogicalType::INVALID;
}

std::string_view IndexConfig::ExpressionText(
  irs::field_id field) const noexcept {
  const auto it = _field_keys.find(field);
  return it == _field_keys.end() || it->second >= expression_texts.size()
           ? std::string_view{}
           : expression_texts[it->second];
}

IndexConfig::ExpressionSlots IndexConfig::SlotsOf(
  std::string_view normalized) const noexcept {
  const auto it = _expressions.find(normalized);
  return it == _expressions.end() ? ExpressionSlots{} : it->second;
}

irs::field_id IndexConfig::FindFieldIdByExpression(
  std::string_view normalized) const noexcept {
  const auto* key = KeyAt(SlotsOf(normalized).first);
  return key ? key->field : irs::field_limits::invalid();
}

ExpressionKeys IndexConfig::FindExpressionKeys(
  std::string_view normalized) const noexcept {
  const auto slots = SlotsOf(normalized);
  return {.term = KeyAt(slots.term), .stored = KeyAt(slots.stored)};
}

bool IndexConfig::StoresExpressionOf(const duckdb::LogicalType& type) const {
  return absl::c_any_of(_expressions, [&](const auto& expression) {
    const auto* stored = KeyAt(expression.second.stored);
    return stored && stored->type == type;
  });
}

const FormKey* IndexConfig::FindKey(irs::field_id field) const noexcept {
  const auto it = _field_keys.find(field);
  return it == _field_keys.end() ? nullptr : &keys[it->second];
}

std::string_view IndexConfig::StoredExpression(
  irs::field_id field) const noexcept {
  const auto* key = FindKey(field);
  const auto* entry = FindEntry(field);
  return key && entry && entry->IsStored() ? std::string_view{key->expression}
                                           : std::string_view{};
}

ColumnTokenizer IndexConfig::Acquire(duckdb::ClientContext& context,
                                     irs::field_id field) const {
  const auto& resolved = TokenizerOf(field);
  if (resolved.curve_code_size) {
    return {
      .analyzer =
        irs::analysis::TokenizerPool::Lease{
          std::make_unique<connector::CurveTokenizer>(resolved.curve_code_size)
            .release()},
      .features = resolved.features,
    };
  }
  if (!resolved.tokenizer) {
    return {.analyzer = irs::analysis::TokenizerPool::Lease{
              std::make_unique<irs::KeywordTokenizer>().release()}};
  }
  return {
    .analyzer =
      irs::analysis::TokenizerPool::Acquire(resolved.tokenizer, context),
    .features = resolved.features,
    .tokenizer_column = resolved.tokenizer_column,
  };
}

duckdb::LogicalTypeId IndexConfig::ResolveTermType(
  irs::field_id field, duckdb::LogicalTypeId values) const {
  const auto& resolved = TokenizerOf(field);
  return resolved.tokenizer ? resolved.tokenizer->Config().term_type : values;
}

const IndexConfig::FieldTokenizer& IndexConfig::TokenizerOf(
  irs::field_id field) const {
  const auto it = _tokenizers.find(field);
  SDB_ASSERT(it != _tokenizers.end());
  return it->second;
}

}  // namespace sdb::search
