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

#include "catalog/entry/inverted_index.h"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

#include <algorithm>
#include <array>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/duck_table_entry.hpp>
#include <duckdb/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <duckdb/catalog/catalog_entry/table_catalog_entry.hpp>
#include <duckdb/catalog/catalog_entry/view_catalog_entry.hpp>
#include <duckdb/catalog/dependency_manager.hpp>
#include <duckdb/common/fault_points.hpp>
#include <duckdb/common/query_context.hpp>
#include <duckdb/common/types/interval.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/parser/expression/columnref_expression.hpp>
#include <duckdb/parser/expression/constant_expression.hpp>
#include <duckdb/parser/parsed_data/alter_job_info.hpp>
#include <duckdb/parser/parsed_data/alter_table_info.hpp>
#include <duckdb/parser/parsed_data/create_index_info.hpp>
#include <duckdb/parser/parsed_data/create_job_info.hpp>
#include <duckdb/parser/parsed_data/drop_info.hpp>
#include <duckdb/parser/parsed_expression_iterator.hpp>
#include <duckdb/parser/qualified_name.hpp>
#include <duckdb/parser/statement/pragma_statement.hpp>
#include <duckdb/storage/data_table.hpp>
#include <duckdb/storage/storage_info.hpp>
#include <duckdb/storage/table/data_table_info.hpp>
#include <duckdb/storage/table/row_group_collection.hpp>
#include <iresearch/analysis/keyword_tokenizer.hpp>
#include <iresearch/utils/log.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <limits>
#include <string>

#include "catalog/catalog.h"
#include "catalog/dependency.h"
#include "catalog/entry/job.h"
#include "catalog/entry/search_table.h"
#include "catalog/persistence/blob.h"
#include "catalog/transaction.h"
#include "connector/column_id.h"
#include "connector/duckdb_reindex_function.h"
#include "connector/primary_key.h"
#include "connector/term_dict.h"
#include "pg/connection_context.h"
#include "query/config.h"
#include "query/config_variable_names.h"
#include "search/scorer_options.h"
#include "search/store.h"

namespace sdb::catalog {
namespace {

constexpr std::string_view kPayloadOption = "sdb_payload";

duckdb::Value Pack(const persistence::InvertedIndexData& data) {
  const auto bytes = persistence::Pack(data);
  return duckdb::Value::BLOB(
    reinterpret_cast<duckdb::const_data_ptr_t>(bytes.data()), bytes.size());
}

std::optional<persistence::InvertedIndexData> Unpack(
  std::string_view index,
  const duckdb::case_insensitive_map_t<duckdb::Value>& options) {
  const auto it = options.find(kPayloadOption);
  if (it == options.end() || it->second.IsNull()) {
    return std::nullopt;
  }
  return persistence::Unpack<persistence::InvertedIndexData>(
    "inverted index", index, duckdb::StringValue::Get(it->second));
}

std::string TopKScorerOption(
  const duckdb::case_insensitive_map_t<duckdb::Value>& options) {
  const auto* value = FindOption(options, kOptimizeTopKSetting);
  if (!value || value->IsNull()) {
    return {};
  }
  return value->DefaultCastAs(duckdb::LogicalType::VARCHAR)
    .GetValue<std::string>();
}

std::shared_ptr<const InvertedIndexConfig> FromPersisted(
  persistence::InvertedIndexData data,
  const duckdb::case_insensitive_map_t<duckdb::Value>& options,
  const duckdb::vector<duckdb::unique_ptr<duckdb::ParsedExpression>>&
    parsed_expressions) {
  InvertedIndexFields fields;
  fields.reserve(data.fields.size());
  for (auto& [field_id, record] : data.fields) {
    fields.emplace(field_id, InvertedIndexField{std::move(record)});
  }
  std::vector<InvertedIndexKey> keys;
  keys.reserve(data.keys.size());
  for (auto& record : data.keys) {
    const auto slot = keys.size();
    const bool has_expression = !record.normalized_expression.empty();
    keys.emplace_back(std::move(record),
                      has_expression && slot < parsed_expressions.size()
                        ? parsed_expressions[slot]->ToString()
                        : std::string{});
  }
  auto config =
    std::make_shared<InvertedIndexConfig>(std::move(keys), std::move(fields));
  if (const auto* row_group_size = FindOption(options, kRowGroupSizeSetting)) {
    config->row_group_size = row_group_size->GetValue<uint32_t>();
  }
  config->pk = data.pk;
  config->top_k_scorer = std::move(data.top_k_scorer);
  if (data.unique_key) {
    config->constraint_keys.push_back(
      {.field = data.unique_key->field,
       .columns = std::move(data.unique_key->columns),
       .expressions = std::move(data.unique_key->expressions)});
  }
  return config;
}

constexpr auto kCreateOnlyOptions = std::to_array({
  kRowGroupSizeSetting,
  kStorePkOption,
  kKeyColumnsOption,
  kOptimizeTopKSetting,
  kPayloadOption,
});

void RequireViewBackedOption(std::string_view name, bool view_backed) {
  if (name == kReindexIntervalSetting && !view_backed) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("option \"", name,
                            "\" only applies to view-backed inverted indexes"));
  }
}

void RequireAlterableOption(std::string_view name) {
  if (absl::c_contains(kCreateOnlyOptions, name)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("option \"", name, "\" cannot be changed with ALTER INDEX"));
  }
  if (!absl::c_contains(kInvertedIndexSettings, name)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("unrecognized parameter \"", name, "\""));
  }
}

duckdb::JobSchedule ReindexSchedule(uint32_t interval_ms) {
  return {.kind = duckdb::JobScheduleKind::AFTER,
          .interval = duckdb::Value::INTERVAL(
            duckdb::Interval::FromMicro(int64_t{interval_ms} * 1000))};
}

void SetJobOwnedBy(duckdb::CatalogTransaction transaction,
                   duckdb::Catalog& catalog, const duckdb::QualifiedName& job,
                   const duckdb::Identifier& owner) {
  duckdb::ChangeOwnershipInfo ownership{
    duckdb::CatalogType::JOB_ENTRY,
    duckdb::AlterEntryData{job, duckdb::OnEntryNotFound::THROW_EXCEPTION},
    duckdb::Identifier{}, owner};
  catalog.Alter(transaction, ownership);
}

}  // namespace

bool IsKnownInvertedIndexOption(std::string_view name) {
  return absl::c_contains(kInvertedIndexSettings, name) ||
         absl::c_contains(kCreateOnlyOptions, name);
}

void BindInvertedIndexOptions(
  duckdb::ClientContext& context,
  duckdb::case_insensitive_map_t<duckdb::Value>& options, bool view_backed,
  bool search_table) {
  for (const auto name : kInvertedIndexSettings) {
    const auto it = options.find(name);
    if (it == options.end()) {
      if (search_table || (name == kReindexIntervalSetting && !view_backed)) {
        continue;
      }
      context.TryGetCurrentSetting(duckdb::Identifier{name}, options[name]);
    } else {
      RequireViewBackedOption(name, view_backed);
      it->second = connector::ValidateSetting(context, name, it->second);
    }
  }
}

InvertedIndexSettings ResolveSettings(
  const duckdb::case_insensitive_map_t<duckdb::Value>& options) {
  const auto get = [&](std::string_view name) -> const duckdb::Value& {
    return options.find(name)->second;
  };
  return {
    .row_group_size = get(kRowGroupSizeSetting).GetValue<uint32_t>(),
    .compaction_interval_ms =
      get(kCompactionIntervalSetting).GetValue<uint32_t>(),
    .segment_memory_max = get(kSegmentMemoryMaxSetting).GetValue<uint64_t>(),
    .segment_docs_max = get(kSegmentDocsMaxSetting).GetValue<uint32_t>(),
    .compaction_max_segments =
      get(kCompactionMaxSegmentsSetting).GetValue<uint32_t>(),
    .compaction_max_segments_bytes =
      get(kCompactionMaxSegmentsBytesSetting).GetValue<uint64_t>(),
    .compaction_floor_segment_bytes =
      get(kCompactionFloorSegmentBytesSetting).GetValue<uint64_t>(),
  };
}

std::vector<std::string> ParseKeyColumns(
  const duckdb::case_insensitive_map_t<duckdb::Value>& options) {
  auto it = options.find(kKeyColumnsOption);
  if (it == options.end()) {
    return {};
  }
  // `text` borrows out of `value`, which owns the (possibly cast) characters
  // for the rest of the scope -- no copy just to split it.
  const auto value = it->second.DefaultCastAs(duckdb::LogicalType::VARCHAR);
  const std::string_view text = duckdb::StringValue::Get(value);
  std::vector<std::string> cols;
  // SkipWhitespace drops the empty and all-whitespace parts, so what survives
  // only needs trimming. The names outlive this scope, so cols owns them
  // rather than viewing into `value`.
  for (std::string_view part :
       absl::StrSplit(text, ',', absl::SkipWhitespace())) {
    cols.emplace_back(absl::StripAsciiWhitespace(part));
  }
  return cols;
}

irs::ColumnOptions InvertedIndexConfig::GetColumnOptions(
  irs::field_id id) const {
  DeclaredCodec declared;
  if (const auto it = declared_compression.find(id);
      it != declared_compression.end()) {
    declared = it->second;
  }
  if (const auto* entry = FindEntry(id)) {
    auto options = entry->column_options;
    if (options.compression == irs::codecs::CodecType::Auto) {
      options.compression = declared.type;
      options.compression_level = declared.compression_level;
    }
    return options;
  }
  if (id <= connector::kMaxRealColumnIdValue) {
    auto distinct = irs::DistinctStats::None;
    for (const auto& key : keys) {
      const auto* included =
        key.column_id == id ? FindEntry(key.field_id) : nullptr;
      if (!included || !included->IsStored()) {
        continue;
      }
      const auto& options = included->column_options;
      distinct = std::max(distinct, options.distinct);
      if (options.compression != irs::codecs::CodecType::Auto) {
        declared.type = options.compression;
        declared.compression_level = options.compression_level;
      }
    }
    return {.compression = declared.type,
            .distinct = distinct,
            .compression_level = declared.compression_level};
  }
  // The pk column is written for every row of every segment, so its validity
  // bitmap is always full. So is a sub-field's: it is only written where its
  // owner had a value of that kind.
  return {.skip_validity = true};
}

irs::field_id InvertedIndexConfig::GetNormColumnId(irs::field_id id) const {
  const auto* entry = FindEntry(id);
  if (!entry) {
    return irs::field_limits::invalid();
  }
  // Norms live in the field's own synthetic column, allocated with it.
  return entry->features.HasFeatures(irs::IndexFeatures::Norm)
           ? entry->synthetic_column
           : irs::field_limits::invalid();
}

irs::FieldKind InvertedIndexConfig::GetFieldKind(irs::field_id id) const {
  if (LookupField(id).entry) {
    return irs::FieldKind::Index;
  }
  return id == connector::term_dict::kPKFieldId || table_columns.contains(id)
           ? irs::FieldKind::Column
           : irs::FieldKind::None;
}

const irs::AnnInfo* InvertedIndexConfig::FindAnn(
  irs::field_id column, irs::VectorMetric metric) const noexcept {
  for (const auto id : AnnFields(column)) {
    const auto& ann = FindEntry(id)->column_options.ann_info;
    if (ann->metric == metric) {
      return &*ann;
    }
  }
  return nullptr;
}

duckdb::optional_ptr<duckdb::Catalog> DictionaryCatalog(
  duckdb::ClientContext& context, duckdb::Catalog& catalog) {
  if (catalog.GetAttached().IsTemporary()) {
    return DefaultSereneDBCatalog(context).get();
  }
  return catalog;
}

duckdb::LogicalType ColumnInput(const duckdb::LogicalType& type) {
  switch (type.id()) {
    case duckdb::LogicalTypeId::LIST:
      return ColumnInput(duckdb::ListType::GetChildType(type));
    case duckdb::LogicalTypeId::ARRAY:
      return ColumnInput(duckdb::ArrayType::GetChildType(type));
    default:
      return type.IsJSONType() ? duckdb::LogicalType::VARCHAR : type;
  }
}

void BindUnboundFields(duckdb::ClientContext& context, duckdb::Catalog& catalog,
                       duckdb::CatalogEntry& relation,
                       duckdb::CreateIndexInfo& info) {
  const auto index = info.GetIndexName().GetIdentifierName();
  auto data = Unpack(index, info.options);
  if (!data) {
    return;
  }
  auto dictionaries = DictionaryCatalog(context, catalog);
  const auto column_type = [&](irs::field_id column_id) {
    if (relation.type == duckdb::CatalogType::VIEW_ENTRY) {
      auto& view = relation.Cast<duckdb::ViewCatalogEntry>();
      view.BindView(context);
      const auto columns = view.GetColumnInfo();
      SDB_ASSERT(columns && column_id < columns->types.size());
      return columns->types[column_id];
    }
    for (const auto& column :
         relation.Cast<duckdb::TableCatalogEntry>().GetColumns().Logical()) {
      if (connector::TableColumnId(column) == column_id) {
        return column.Type();
      }
    }
    SDB_ASSERT(false);
    return duckdb::LogicalType{duckdb::LogicalType::INVALID};
  };
  bool bound = false;
  for (auto& [field_id, record] : data->fields) {
    if (record.text_dictionary == 0 || !record.tokenizer.empty()) {
      continue;
    }
    const auto dict =
      dictionaries
        ? dictionaries->Cast<SereneDBCatalog>().FindIn<TokenizerCatalogEntry>(
            dictionaries->GetCatalogTransaction(context),
            record.text_dictionary)
        : nullptr;
    if (!dict) {
      continue;
    }
    const auto key =
      absl::c_find_if(data->keys, [&](const persistence::KeyRecord& key) {
        return key.field_id == field_id;
      });
    SDB_ASSERT(key != data->keys.end());
    const auto type = key->normalized_expression.empty()
                        ? column_type(key->column_id)
                        : key->type;
    try {
      SDB_IF_FAILURE("inverted_index_field_binding_fails") {
        THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
      }
      record.tokenizer = PackTokenizerOptions(
        dict->GetTokenizer()->Bind(context, ColumnInput(type))->Config());
      bound = true;
    } catch (const std::exception& e) {
      SDB_WARN(GENERAL, "index \"", index, "\": text search dictionary \"",
               dict->name.GetIdentifierName(),
               "\" does not apply to its column, so the index fails when "
               "used: ",
               e.what());
    }
  }
  if (bound) {
    info.options.insert_or_assign(kPayloadOption, Pack(*data));
  }
}

IndexTokenizers::IndexTokenizers(duckdb::ClientContext& context,
                                 duckdb::Catalog& catalog,
                                 const InvertedIndexConfig& config)
  : _context{&context} {
  const bool temporary = catalog.GetAttached().IsTemporary();
  auto dictionaries = DictionaryCatalog(context, catalog);
  const auto find = [&](const InvertedIndexField& field) {
    const auto dict =
      dictionaries
        ? dictionaries->Cast<SereneDBCatalog>().FindIn<TokenizerCatalogEntry>(
            dictionaries->GetCatalogTransaction(context), field.text_dictionary)
        : nullptr;
    if (!dict && temporary) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                      ERR_MSG("text search dictionary with OID ",
                              field.text_dictionary, " does not exist"));
    }
    return dict;
  };
  const auto& bindings = config.Bindings();
  for (const auto& [field_id, field] : config.fields) {
    Field resolved;
    if (field.HasTextDictionary()) {
      const auto dict = find(field);
      if (!dict) {
        continue;
      }
      const auto it = bindings.find(field_id);
      if (it == bindings.end()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
          ERR_MSG("text search dictionary \"", dict->name.GetIdentifierName(),
                  "\" does not apply to the column an earlier release indexed "
                  "with it"),
          ERR_HINT("Drop the index and create it again."));
      }
      resolved.binding = it->second;
      resolved.features = field.features.GetIndexFeatures();
      if (!field.features.HasFeatures(irs::IndexFeatures::Norm)) {
        resolved.tokenizer_column = field.synthetic_column;
      }
    }
    for (const auto id : {field_id, field.synthetic_column}) {
      if (irs::field_limits::valid(id)) {
        _fields.try_emplace(id, resolved);
      }
    }
  }
}

ColumnTokenizer IndexTokenizers::Acquire(irs::field_id field_id) const {
  const auto it = _fields.find(field_id);
  if (it == _fields.end()) {
    return {};
  }
  const auto& field = it->second;
  if (!field.binding) {
    return {.analyzer = Tokenizer::TokenizerWrapper{
              std::make_unique<irs::KeywordTokenizer>().release(),
              Tokenizer::Deleter{}}};
  }
  return {.analyzer = field.binding->Acquire(*_context),
          .features = field.features,
          .tokenizer_column = field.tokenizer_column};
}

duckdb::LogicalTypeId IndexTokenizers::Terms(
  irs::field_id field_id, duckdb::LogicalTypeId values) const {
  const auto it = _fields.find(field_id);
  return it != _fields.end() && it->second.binding ? it->second.binding->Terms()
                                                   : values;
}

InvertedIndexConfig::InvertedIndexConfig(
  std::vector<InvertedIndexKey> index_keys, InvertedIndexFields index_fields)
  : keys{std::move(index_keys)}, fields{std::move(index_fields)} {
  const auto stored = [&](uint32_t key) {
    return FindEntry(keys[key].field_id)->IsStored();
  };
  for (uint32_t i = 0; i < keys.size(); ++i) {
    const auto& key = keys[i];
    _field_keys.try_emplace(key.field_id, i);
    if (irs::field_limits::valid(key.column_id)) {
      _column_fields.try_emplace(key.column_id, key.field_id);
    }
    const auto* entry = FindEntry(key.field_id);
    SDB_ASSERT(entry);
    if (const auto& ann = entry->column_options.ann_info) {
      SDB_ASSERT(entry->IsStored());
      auto& ids = anns[ann->column_id];
      if (!absl::c_linear_search(ids, ann->index_id)) {
        ids.push_back(ann->index_id);
      }
    }
    if (key.normalized_expression.empty()) {
      continue;
    }
    auto& slots =
      _expressions.try_emplace(key.normalized_expression).first->second;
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
      slots.term = i;
    }
  }
  for (const auto& [owner, field] : fields) {
    if (irs::field_limits::valid(field.synthetic_column)) {
      _owners.try_emplace(field.synthetic_column, owner);
    }
    if (field.HasTextDictionary() && !field.tokenizer.empty()) {
      _bindings.try_emplace(
        owner, std::make_shared<const TokenizerBinding>(UnpackBoundOptions(
                 absl::StrCat(field.text_dictionary), field.tokenizer)));
    }
  }
}

InvertedIndexConfig::ExpressionSlots InvertedIndexConfig::SlotsOf(
  std::string_view normalized) const noexcept {
  const auto it = _expressions.find(normalized);
  return it == _expressions.end() ? ExpressionSlots{} : it->second;
}

irs::field_id InvertedIndexConfig::FindFieldIdByExpression(
  std::string_view normalized) const noexcept {
  const auto* key = KeyAt(SlotsOf(normalized).first);
  return key ? key->field_id : irs::field_limits::invalid();
}

ExpressionKeys InvertedIndexConfig::FindExpressionKeys(
  std::string_view normalized) const noexcept {
  const auto slots = SlotsOf(normalized);
  return {.term = KeyAt(slots.term), .stored = KeyAt(slots.stored)};
}

const InvertedIndexKey* InvertedIndexConfig::FindKey(
  irs::field_id field_id) const noexcept {
  const auto it = _field_keys.find(field_id);
  return it == _field_keys.end() ? nullptr : &keys[it->second];
}

std::string_view InvertedIndexConfig::StoredExpression(
  irs::field_id field_id) const noexcept {
  const auto* key = FindKey(field_id);
  const auto* entry = FindEntry(field_id);
  if (!key || !entry || !entry->IsStored()) {
    return {};
  }
  return key->normalized_expression;
}

const InvertedIndexField* InvertedIndexConfig::FindEntry(
  irs::field_id field_id) const noexcept {
  const auto it = fields.find(field_id);
  return it == fields.end() ? nullptr : &it->second;
}

irs::field_id InvertedIndexConfig::TermField(
  irs::field_id column_id) const noexcept {
  const auto it = _column_fields.find(column_id);
  return it == _column_fields.end() ? column_id : it->second;
}

irs::field_id InvertedIndexConfig::ColumnOf(
  irs::field_id field_id) const noexcept {
  const auto* key = FindKey(field_id);
  return key && irs::field_limits::valid(key->column_id) ? key->column_id
                                                         : field_id;
}

InvertedIndexFieldLookup InvertedIndexConfig::LookupField(
  irs::field_id field_id) const noexcept {
  if (const auto* own = FindEntry(field_id)) {
    return {field_id, own};
  }
  const auto it = _owners.find(field_id);
  if (it == _owners.end()) {
    return {};
  }
  return {it->second, FindEntry(it->second)};
}

bool InvertedIndexConfig::IsKeywordField(
  irs::field_id field_id) const noexcept {
  const auto lookup = LookupField(field_id);
  if (!lookup.entry || !lookup.entry->IsTermDict()) {
    return false;
  }
  return !lookup.entry->HasTextDictionary() || lookup.entry->is_keyword;
}

duckdb::LogicalType InvertedIndexConfig::ExpressionType(
  irs::field_id field_id) const noexcept {
  const auto* key = FindKey(field_id);
  return key ? key->type : duckdb::LogicalType::INVALID;
}

std::string InvertedIndexConfig::ExpressionText(irs::field_id field_id) const {
  const auto* key = FindKey(field_id);
  return key ? key->expression_text : std::string{};
}

std::optional<ScorerOptions> TopKScorer(
  duckdb::ClientContext& context,
  const duckdb::case_insensitive_map_t<duckdb::Value>& options) {
  const auto text = TopKScorerOption(options);
  if (text.empty()) {
    return std::nullopt;
  }
  return search::ParseScorerExpression(&context, text);
}

persistence::InvertedIndexData InvertedIndexEntry::ToPersisted() const {
  persistence::InvertedIndexData data{.pk = _config->pk,
                                      .top_k_scorer = _config->top_k_scorer};
  data.keys.reserve(_config->keys.size());
  for (const auto& key : _config->keys) {
    data.keys.emplace_back(key);
  }
  data.fields.reserve(_config->fields.size());
  for (const auto& [field_id, field] : _config->fields) {
    auto& record = data.fields.emplace(field_id, field).first->second;
    SDB_IF_FAILURE("inverted_index_fields_without_binding") {
      record.tokenizer.clear();
    }
  }
  SDB_ASSERT(_config->constraint_keys.size() <= 1);
  if (!_config->constraint_keys.empty()) {
    const auto& key = _config->constraint_keys.front();
    data.unique_key =
      persistence::UniqueKeyRecord{.field = key.field,
                                   .columns = key.columns,
                                   .expressions = key.expressions};
  }
  return data;
}

InvertedIndexEntry::InvertedIndexEntry(
  duckdb::Catalog& catalog, duckdb::SchemaCatalogEntry& schema,
  duckdb::CreateIndexInfo& info,
  duckdb::optional_ptr<duckdb::TableCatalogEntry> table)
  : duckdb::IndexCatalogEntry{catalog, schema, info},
    _relation_name{info.table},
    _tablespace{info.tablespace_oid} {
  const duckdb::IdentifierEquality same_name{catalog.IsCaseSensitive()};
  const auto unqualify = [&](duckdb::ParsedExpression& expression) {
    duckdb::ParsedExpressionIterator::VisitExpressionMutable<
      duckdb::ColumnRefExpression>(
      expression, [&](duckdb::ColumnRefExpression& reference) {
        auto& names = reference.ColumnNamesMutable();
        if (reference.IsQualified() &&
            same_name(names[names.size() - 2], info.table)) {
          names.erase(names.begin(), names.end() - 1);
        }
      });
  };
  for (auto& expression : parsed_expressions) {
    unqualify(*expression);
  }
  if (where_clause) {
    unqualify(*where_clause);
  }
  if (table) {
    _search_table = table->Cast<SearchTableEntry>().Storage();
  }
  if (auto data =
        Unpack(info.GetIndexName().GetIdentifierName(), info.options)) {
    _config = FromPersisted(std::move(*data), options, parsed_expressions);
    options.erase(kPayloadOption);
  }
}

duckdb::unique_ptr<duckdb::CreateInfo> InvertedIndexEntry::GetInfo() const {
  auto info = duckdb::IndexCatalogEntry::GetInfo();
  info->Cast<duckdb::CreateIndexInfo>().options.insert_or_assign(
    kPayloadOption, Pack(ToPersisted()));
  info->tablespace_oid = _tablespace;
  return info;
}

duckdb::unique_ptr<duckdb::CreateInfo> InvertedIndexEntry::GetInfo(
  duckdb::CatalogTransaction transaction) const {
  auto info = GetInfo();
  if (!ViewBacked()) {
    return info;
  }
  uint32_t interval_ms = 0;
  if (const auto job = ReindexJob(transaction)) {
    const auto& schedule = job->Cast<JobCatalogEntry>().Schedule();
    interval_ms = static_cast<uint32_t>(std::clamp<int64_t>(
      duckdb::Interval::GetMilli(duckdb::IntervalValue::Get(schedule.interval)),
      1, std::numeric_limits<uint32_t>::max()));
  }
  info->Cast<duckdb::CreateIndexInfo>().options.insert_or_assign(
    kReindexIntervalSetting, duckdb::Value::UINTEGER(interval_ms));
  return info;
}

duckdb::Identifier InvertedIndexEntry::GetTableName() const {
  auto& owner = catalog.Cast<BaseCatalog>();
  const CommittedView view;
  const auto relation =
    owner.LookupOid(view.Transaction(owner.GetDatabase()), table_oid);
  return relation ? relation->name : _relation_name;
}

duckdb::optional_ptr<duckdb::CatalogEntry> InvertedIndexEntry::GetRelation(
  duckdb::CatalogTransaction transaction) const {
  return catalog.Cast<BaseCatalog>().LookupOid(transaction, table_oid);
}

duckdb::unique_ptr<duckdb::CatalogEntry> InvertedIndexEntry::AlterEntry(
  duckdb::CatalogTransaction transaction, duckdb::AlterInfo& info) {
  if (info.type == duckdb::AlterType::REPLACE_DEFINITION) {
    auto& definition = info.Cast<duckdb::ReplaceDefinitionInfo>()
                         .definition->Cast<duckdb::CreateIndexInfo>();
    auto result = duckdb::make_uniq<InvertedIndexEntry>(
      catalog, ParentSchema(transaction.GetContext()), definition, nullptr);
    result->_storage = _storage;
    result->_search_table = _search_table;
    return std::move(result);
  }
  if (info.type != duckdb::AlterType::ALTER_INDEX) {
    return duckdb::IndexCatalogEntry::AlterEntry(transaction, info);
  }
  auto& index_alter = info.Cast<duckdb::AlterIndexInfo>();
  auto& context = transaction.GetContext();
  auto result = Copy(context);
  auto& new_options = result->Cast<InvertedIndexEntry>().options;
  const bool view_backed = ViewBacked();
  std::optional<duckdb::Value> reindex_interval;
  switch (index_alter.alter_index_type) {
    case duckdb::AlterIndexType::SET_INDEX_OPTIONS: {
      auto& options = index_alter.Cast<duckdb::SetIndexOptionsInfo>().options;
      if (auto node = options.extract(kReindexIntervalSetting)) {
        RequireViewBackedOption(node.key(), view_backed);
        reindex_interval =
          connector::ValidateSetting(context, node.key(), node.mapped());
      }
      for (const auto name : connector::SortedOptionNames(options)) {
        RequireAlterableOption(name);
        if (_search_table) {
          RequireSearchTableIndexOption(name);
        }
        new_options[name] =
          connector::ValidateSetting(context, name, options.find(name)->second);
      }
      break;
    }
    case duckdb::AlterIndexType::RESET_INDEX_OPTIONS: {
      auto& reset = index_alter.Cast<duckdb::ResetIndexOptionsInfo>();
      auto& options = reset.options;
      if (options.extract(duckdb::Identifier{kReindexIntervalSetting}) &&
          view_backed) {
        context.TryGetCurrentSetting(
          duckdb::Identifier{kReindexIntervalSetting},
          reindex_interval.emplace());
      }
      for (const auto name : connector::SortedOptionNames(options)) {
        RequireAlterableOption(name);
        if (_search_table) {
          RequireSearchTableIndexOption(name);
        }
        auto& value = new_options[name];
        if (const auto it = reset.values.find(name); it != reset.values.end()) {
          value = it->second;
        } else {
          context.TryGetCurrentSetting(duckdb::Identifier{name}, value);
          reset.values.emplace(name, value);
        }
      }
      SDB_IF_FAILURE("reset_options_without_values") { reset.values.clear(); }
      break;
    }
    default:
      return duckdb::CatalogEntry::AlterEntry(transaction, info);
  }
  if (reindex_interval &&
      info.bind_mode != duckdb::AlterBindMode::SKIP_BINDING) {
    AlterReindexJob(transaction, reindex_interval->IsNull()
                                   ? 0
                                   : reindex_interval->GetValue<uint32_t>());
  }
  if (_storage) {
    auto settings = ResolveSettings(new_options);
    SessionOf(context, catalog)
      .DeferToCommit([storage = _storage, settings = std::move(settings)] {
        storage->ApplyOptions(settings);
      });
  }
  return result;
}

void InvertedIndexEntry::CreateReindexJob(
  duckdb::CatalogTransaction transaction, uint32_t interval_ms) {
  if (interval_ms == 0) {
    return;
  }
  duckdb::CreateJobInfo create;
  create.SetQualifiedName(GetQualifiedName(name));
  create.schedule = ReindexSchedule(interval_ms);
  auto body = duckdb::make_uniq<duckdb::PragmaStatement>();
  body->info->name = duckdb::Identifier{connector::kReindexByIdPragma};
  body->info->parameters.emplace_back(
    duckdb::ConstantExpression::FromValue(duckdb::Value::BIGINT(oid)));
  create.body.push_back(std::move(body));
  const auto relation = GetRelation(transaction);
  SDB_ASSERT(relation);
  create.permissions.owner = relation->permissions.owner;
  catalog.CreateJob(transaction.GetContext(), create);
  SetJobOwnedBy(transaction, catalog, GetQualifiedName(name), name);
}

duckdb::optional_ptr<duckdb::CatalogEntry> InvertedIndexEntry::ReindexJob(
  duckdb::CatalogTransaction transaction) const {
  const auto owned = OwnedEntries(transaction, *this);
  const auto job = absl::c_find_if(owned, [](const auto& entry) {
    return entry.get().type == duckdb::CatalogType::JOB_ENTRY;
  });
  if (job == owned.end()) {
    return nullptr;
  }
  return job->get();
}

void InvertedIndexEntry::AlterReindexJob(duckdb::CatalogTransaction transaction,
                                         uint32_t interval_ms) {
  const auto job = ReindexJob(transaction);
  if (!job) {
    CreateReindexJob(transaction, interval_ms);
    return;
  }
  const auto job_name = GetQualifiedName(job->name);
  if (interval_ms == 0) {
    SetJobOwnedBy(transaction, catalog, job_name, duckdb::Identifier{});
    duckdb::DropInfo drop;
    drop.type = duckdb::CatalogType::JOB_ENTRY;
    drop.SetQualifiedName(job_name);
    catalog.DropEntry(transaction.GetContext(), drop);
    return;
  }
  duckdb::AlterJobInfo alter{
    duckdb::AlterJobType::SET_SCHEDULE,
    duckdb::AlterEntryData{job_name, duckdb::OnEntryNotFound::THROW_EXCEPTION}};
  alter.schedule = ReindexSchedule(interval_ms);
  catalog.Alter(transaction, alter);
}

duckdb::unique_ptr<duckdb::CatalogEntry> InvertedIndexEntry::Copy(
  duckdb::ClientContext& context) const {
  auto info_copy = duckdb::IndexCatalogEntry::GetInfo();
  auto& index_info = info_copy->Cast<duckdb::CreateIndexInfo>();
  index_info.tablespace_oid = _tablespace;
  auto result = duckdb::make_uniq<InvertedIndexEntry>(
    catalog, ParentSchema(context), index_info, nullptr);
  result->_storage = _storage;
  result->_search_table = _search_table;
  result->_config = _config;
  return std::move(result);
}

void InvertedIndexEntry::BeforeDrop(duckdb::CatalogTransaction transaction) {
  if (_search_table && transaction.HasContext()) {
    _search_table->ClaimLayout(transaction.GetContext(),
                               GetTableName().GetIdentifierName(),
                               search::TableChange::Layout);
  }
}

void InvertedIndexEntry::OnDrop() {
  if (_storage) {
    _storage->MarkDropped();
  }
  if (_search_table) {
    _retired = true;
    _search_table->RemoveIndexConfig(oid);
  }
}

duckdb::optional_idx InvertedIndexEntry::GetDataVersion(
  duckdb::ClientContext& context) const {
  const auto* store = VersionedStore();
  if (!store) {
    return {};
  }
  return SessionOf(context, catalog).SearchTxn().PlanVersion(*store);
}

duckdb::optional_idx InvertedIndexEntry::GetLayoutVersion(
  duckdb::ClientContext& context) const {
  const auto* store = VersionedStore();
  if (!store) {
    return {};
  }
  return SessionOf(context, catalog).SearchTxn().LayoutVersion(*store);
}

InvertedIndexEntry::~InvertedIndexEntry() {
  if (_retired) {
    _search_table->ReleaseRetiredConfig(oid);
  }
}

void InvertedIndexEntry::Rollback(duckdb::CatalogEntry& prev_entry) {
  if (CreatedObject(prev_entry)) {
    OnDrop();
  }
}

bool InvertedIndexEntry::ScanColumnSegmentInfo(
  const duckdb::QueryContext& context,
  duckdb::ColumnSegmentInfoScanState& state,
  duckdb::vector<duckdb::ColumnSegmentInfo>& result) const {
  auto client = context.GetClientContext();
  if (!client) {
    return false;
  }
  auto relation = GetRelation(catalog.GetCatalogTransaction(*client));
  if (!relation) {
    return false;
  }
  auto& table = relation->Cast<duckdb::TableCatalogEntry>();
  if (_search_table) {
    return table.ScanColumnSegmentInfo(context, state, result);
  }
  if (state.position++ != 0 || !_storage) {
    return false;
  }
  const auto keys = connector::primary_key::KeyColumns(table);
  const auto key_column =
    keys.empty() ? duckdb::COLUMN_IDENTIFIER_ROW_ID
                 : table.GetColumns().LogicalToPhysical(keys.front()).index;
  const auto latest = _storage->GetTable().State();
  result = SearchTableEntry::ColumnSegmentRows(
    context, latest->reader, table, key_column,
    state.options.include_segment_info);
  return true;
}

std::vector<duckdb::reference<InvertedIndexEntry>> InvertedIndexEntries(
  BaseCatalog& catalog) {
  std::vector<duckdb::reference<InvertedIndexEntry>> indexes;
  catalog.ScanSchemas([&](Schema& schema) {
    schema.Scan(
      duckdb::CatalogType::INDEX_ENTRY, [&](duckdb::CatalogEntry& entry) {
        if (IsInvertedIndex(entry.Cast<duckdb::IndexCatalogEntry>())) {
          indexes.emplace_back(entry.Cast<InvertedIndexEntry>());
        }
      });
  });
  return indexes;
}

}  // namespace sdb::catalog
