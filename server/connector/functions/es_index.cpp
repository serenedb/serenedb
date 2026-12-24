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

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>
#include <simdjson.h>

#include <algorithm>
#include <exception>
#include <iresearch/catalog/catalog.hpp>
#include <iresearch/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry_retriever.hpp>
#include <iresearch/catalog/permissions.hpp>
#include <iresearch/common/enums/database_modification_type.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/main/database_manager.hpp>
#include <iresearch/parser/constraints/unique_constraint.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/operator_expression.hpp>
#include <iresearch/parser/parsed_data/alter_table_info.hpp>
#include <iresearch/parser/parsed_data/create_index_info.hpp>
#include <iresearch/parser/parsed_data/create_schema_info.hpp>
#include <iresearch/parser/parsed_data/create_table_info.hpp>
#include <iresearch/parser/parsed_data/create_tokenizer_info.hpp>
#include <iresearch/parser/parsed_data/drop_info.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/parsed_data/bound_create_table_info.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/catalog.h"
#include "catalog/entry/inverted_index.h"
#include "catalog/entry/search_table.h"
#include "connector/column_id.h"
#include "connector/common.h"
#include "connector/functions/es.h"
#include "connector/functions/es_alias.h"
#include "connector/functions/es_analyzer.h"
#include "connector/functions/es_common.h"
#include "connector/functions/es_date.h"
#include "connector/functions/es_mapping.h"
#include "connector/functions/es_settings.h"
#include "connector/inverted_index_bind.h"
#include "pg/connection_context.h"
#include "search/store.h"
#include "server/utils/simdjson_sink.h"

namespace sdb::connector {
namespace {

struct TextColumn {
  std::string_view name;
  std::string dictionary;
};

duckdb::optional_ptr<duckdb::SchemaCatalogEntry> EsSchema(
  duckdb::ClientContext& context) {
  auto& db_catalog = duckdb::Catalog::GetCatalog(
    context, duckdb::DatabaseManager::GetDefaultDatabase(context));
  return db_catalog.GetSchema(context, duckdb::Identifier{kEsSchema},
                              duckdb::OnEntryNotFound::RETURN_NULL);
}

// Every inverted index over `table`, taken off the schema entry the table
// already names: the index set is the table's own sibling.
void VisitInvertedIndexes(
  duckdb::ClientContext& context, duckdb::TableCatalogEntry& table,
  absl::FunctionRef<void(catalog::InvertedIndexEntry&)> visitor) {
  std::vector<std::reference_wrapper<catalog::InvertedIndexEntry>> indexes;
  table.ParentSchema(context).Scan(
    context, duckdb::CatalogType::INDEX_ENTRY,
    [&](duckdb::CatalogEntry& entry) {
      auto& index = entry.Cast<duckdb::IndexCatalogEntry>();
      if (index.table_oid == table.oid && catalog::IsInvertedIndex(index)) {
        indexes.emplace_back(entry.Cast<catalog::InvertedIndexEntry>());
      }
    });
  for (auto& index : indexes) {
    visitor(index.get());
  }
}

irs::containers::FlatHashSet<ColumnId> InvertedColumns(
  duckdb::ClientContext& context, duckdb::TableCatalogEntry& table) {
  irs::containers::FlatHashSet<ColumnId> columns;
  VisitInvertedIndexes(context, table, [&](catalog::InvertedIndexEntry& index) {
    for (const auto id : index.column_ids) {
      columns.insert(TableColumnId(table.GetColumn(duckdb::LogicalIndex{id})));
    }
  });
  return columns;
}

// ES index-name rules (subset): lowercase, no spaces, not starting with
// -/_/+, none of \ / * ? " < > | , #. Stricter than ES in that the allowed
// set is a whitelist, which keeps the names safe inside double-quoted SQL
// identifiers composed by the HTTP handlers.
void ValidateIndexName(std::string_view name) {
  bool ok = !name.empty() && name.size() <= 255 && name != "." &&
            name != ".." && name.front() != '-' && name.front() != '_' &&
            name.front() != '+';
  if (ok) {
    ok = absl::c_all_of(name, [](char c) {
      return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' ||
             c == '_' || c == '+' || c == '.';
    });
  }
  if (!ok) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_NAME),
                    ERR_MSG("Invalid index name [", name,
                            "], must be lowercase alphanumerics, '-', '_', "
                            "'+' or '.', not starting with '-', '_' or '+'"));
  }
}

std::string_view LogicalToEsType(const duckdb::LogicalType& type,
                                 bool inverted) {
  switch (type.id()) {
    case duckdb::LogicalTypeId::VARCHAR:
      return inverted ? "text" : "keyword";
    case duckdb::LogicalTypeId::BIGINT:
      return "long";
    case duckdb::LogicalTypeId::INTEGER:
      return "integer";
    case duckdb::LogicalTypeId::DOUBLE:
      return "double";
    case duckdb::LogicalTypeId::FLOAT:
      return "float";
    case duckdb::LogicalTypeId::BOOLEAN:
      return "boolean";
    case duckdb::LogicalTypeId::TIMESTAMP:
      return "date";
    default:
      return {};
  }
}

duckdb::ColumnDefinition FieldColumn(std::string_view name,
                                     const EsFieldMapping& field,
                                     std::string_view analyzer) {
  duckdb::ColumnDefinition column{duckdb::Identifier{name},
                                  EsTypeToLogical(name, field.type)};
  for (const auto& [sub, ignore_above] : field.fields) {
    column.TagsMutable()[absl::StrCat(kEsFieldsTag, sub)] = ignore_above;
  }
  if (!field.ignore_above.empty()) {
    column.TagsMutable()[std::string{kEsIgnoreAboveTag}] = field.ignore_above;
  }
  if (!field.meta.empty()) {
    column.TagsMutable()[std::string{kEsMetaTag}] = field.meta;
  }
  if (!analyzer.empty()) {
    column.TagsMutable()[std::string{kEsAnalyzerTag}] = analyzer;
  }
  if (!field.format.empty()) {
    column.TagsMutable()[std::string{kEsFormatTag}] = field.format;
  }
  if (field.store) {
    column.TagsMutable()[std::string{kEsStoreTag}] = "true";
  }
  return column;
}

EsTypeMapping ParseCreateIndexBody(std::string_view index,
                                   std::string_view body) {
  EsTypeMapping mapping;
  std::map<std::string, std::string> analyzers;
  if (body.empty()) {
    return mapping;
  }
  const auto fail = [&](std::string_view reason) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("Failed to parse mapping for index [", index, "]: ", reason));
  };
  try {
    utils::JsonParser json;
    if (const auto ec = json.Parse(body); ec != simdjson::SUCCESS) {
      fail(simdjson::error_message(ec));
    }
    for (auto section : json.Document().get_object()) {
      const std::string_view key = section.unescaped_key();
      simdjson::ondemand::value value = section.value();
      const auto refuse = [&](auto... reason) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                        ERR_MSG(reason...));
      };
      if (key != "settings" && key != "mappings" && key != "aliases") {
        refuse("unknown key [", key, "] for create index");
      }
      if (value.type() != simdjson::ondemand::json_type::object) {
        refuse("key [", key, "] must be an object");
      }
      if (key == "settings") {
        analyzers = CheckEsSettings(value);
      } else if (key == "mappings") {
        mapping = ParseEsMapping(value.get_object());
      }
    }
  } catch (const simdjson::simdjson_error& error) {
    fail(error.what());
  }
  mapping.analyzers = std::move(analyzers);
  return mapping;
}

std::unique_ptr<duckdb::FunctionData> EsAcknowledgedBind(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  auto data = BindEsIndexArgs(input);
  if (input.binder) {
    input.binder->GetStatementProperties().RegisterDBModify(
      duckdb::Catalog::GetCatalog(
        context, duckdb::DatabaseManager::GetDefaultDatabase(context)),
      context,
      duckdb::DatabaseModificationType::CREATE_CATALOG_ENTRY |
        duckdb::DatabaseModificationType::DROP_CATALOG_ENTRY);
  }
  return_types.push_back(duckdb::LogicalType::BOOLEAN);
  names.push_back("acknowledged");
  return data;
}

// The backfill-free tail of CREATE INDEX ... USING inverted: no row has a value
// in the columns yet, since they were created in the same call.
void IndexTextColumns(duckdb::ClientContext& context,
                      duckdb::TableCatalogEntry& table,
                      std::span<const TextColumn> text_columns) {
  const auto index_name =
    absl::StrCat(table.name.GetIdentifierName(), kEsTextIndexSuffix);
  duckdb::CreateIndexInfo info;
  info.SetSchema(duckdb::Identifier{kEsSchema});
  info.SetIndexName(duckdb::Identifier{index_name});
  info.table = table.name;
  info.index_type = catalog::kInvertedIndexTypeName;
  std::vector<std::unique_ptr<duckdb::Expression>> bound_expressions;
  bound_expressions.reserve(text_columns.size());
  irs::containers::ReserveMore(info.column_ids, text_columns.size());
  irs::containers::ReserveMore(info.column_opclass_options,
                               text_columns.size());
  irs::containers::ReserveMore(info.column_opclasses, text_columns.size());
  irs::containers::ReserveMore(info.parsed_expressions, text_columns.size());
  auto& schema = table.ParentSchema(context);
  duckdb::LogicalDependencyList dictionaries;
  for (const auto& [name, dictionary] : text_columns) {
    CreateEsDictionary(context, dictionary, table);
    auto entry = ResolveOpclassTokenizer(context, schema, dictionary);
    SDB_ASSERT(entry);
    dictionaries.AddDependency(*entry);
    const duckdb::Identifier column{name};
    SDB_ASSERT(table.GetColumns().ColumnExists(column));
    const auto& definition = table.GetColumns().GetColumn(column);
    bound_expressions.emplace_back(
      std::make_unique<duckdb::BoundColumnRefExpression>(
        definition.Type(), duckdb::ColumnBinding{
                             duckdb::TableIndex{0},
                             duckdb::ProjectionIndex{info.column_ids.size()}}));
    info.column_ids.emplace_back(definition.Physical().index);
    info.parsed_expressions.emplace_back(
      std::make_unique<duckdb::ColumnRefExpression>(column));
    info.column_opclasses.emplace_back(dictionary);
    info.column_opclass_options.emplace_back(std::nullopt);
  }
  catalog::BindInvertedIndexOptions(context, info.options, false, false);
  info.dependencies = dictionaries;
  const auto& storage = table.Cast<catalog::SearchTableEntry>().Storage();
  storage->ClaimLayout(context, table.name.GetIdentifierName(),
                       search::TableChange::Layout);
  const auto transaction =
    schema.ParentCatalog().GetCatalogTransaction(context);
  if (auto existing =
        schema.GetEntry(transaction, duckdb::CatalogType::INDEX_ENTRY,
                        duckdb::Identifier{index_name})) {
    info.table_oid = table.oid;
    catalog::InvertedIndexEntry added{schema.ParentCatalog(), schema, info,
                                      &table};
    added.SetConfig(BindInvertedIndexConfig(
      context, added, table, bound_expressions, duckdb::LogicalType::INVALID));
    auto extended =
      existing->Cast<catalog::InvertedIndexEntry>().InfoWithKeysOf(added);
    for (const auto& dictionary : dictionaries.Set()) {
      extended->dependencies.AddDependency(dictionary);
    }
    duckdb::ReplaceDefinitionInfo replace{std::move(extended)};
    schema.Alter(transaction, replace);
    return;
  }
  auto entry = schema.CreateIndex(transaction, info, table);
  SDB_ASSERT(entry);
  auto& index_entry = entry->Cast<catalog::InvertedIndexEntry>();
  index_entry.SetConfig(BindInvertedIndexConfig(context, index_entry, table,
                                                bound_expressions,
                                                duckdb::LogicalType::INVALID));
  storage->BeginIndexBuild(context, index_entry.oid, index_entry.Config())
    .Finish();
}

void EsCreateIndexExecute(duckdb::ClientContext& context,
                          duckdb::TableFunctionInput& input,
                          duckdb::DataChunk& output) {
  auto& state = input.global_state->Cast<EsOnceState>();
  if (state.done) {
    output.SetChildCardinality(0);
    return;
  }
  state.done = true;
  auto& data = input.bind_data->Cast<EsIndexBindData>();

  const auto mapping = ParseCreateIndexBody(data.index, data.body);
  auto aliases = ReadEsIndexAliases(data.index, data.body);
  CreateEsIndex(context, state.role, data.index, mapping);
  if (!aliases.empty()) {
    ApplyEsAliasActions(context, state.role, aliases);
  }

  output.SetChildCardinality(1);
  duckdb::FlatVector::GetDataMutable<bool>(output.data[0])[0] = true;
}

void EsDropIndexExecute(duckdb::ClientContext& context,
                        duckdb::TableFunctionInput& input,
                        duckdb::DataChunk& output) {
  auto& state = input.global_state->Cast<EsOnceState>();
  if (state.done) {
    output.SetChildCardinality(0);
    return;
  }
  state.done = true;
  auto& data = input.bind_data->Cast<EsIndexBindData>();

  ValidateIndexName(data.index);

  auto& db_catalog = duckdb::Catalog::GetCatalog(
    context, duckdb::DatabaseManager::GetDefaultDatabase(context));
  const duckdb::QualifiedName qname{db_catalog.GetName(),
                                    duckdb::Identifier{kEsSchema},
                                    duckdb::Identifier{data.index}};
  // ES "no such index" covers both a missing name and a name that resolves
  // to a non-table relation, so gate the drop on an actual table existing.
  duckdb::CatalogEntryRetriever retriever{context, state.role};
  auto table = retriever.GetEntry(
    duckdb::AclMode::NoRights,
    duckdb::EntryLookupInfo{duckdb::CatalogType::TABLE_ENTRY, qname},
    duckdb::OnEntryNotFound::RETURN_NULL);
  if (table && catalog::ReadEsAlias(*table)) {
    ThrowMatchesAlias(data.index);
  }
  if (!table || table->type != duckdb::CatalogType::TABLE_ENTRY) {
    ThrowNoSuchIndex(data.index);
  }
  duckdb::Check<duckdb::AclMode::Drop>(context, state.role, *table).Require();
  duckdb::DropInfo drop;
  drop.type = duckdb::CatalogType::TABLE_ENTRY;
  drop.SetQualifiedName(qname);
  drop.cascade = true;
  drop.if_not_found = duckdb::OnEntryNotFound::RETURN_NULL;
  db_catalog.DropEntry(context, drop);

  output.SetChildCardinality(1);
  duckdb::FlatVector::GetDataMutable<bool>(output.data[0])[0] = true;
}

std::unique_ptr<duckdb::FunctionData> EsMappingBind(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  auto data = BindEsIndexArgs(input);
  return_types.push_back(duckdb::LogicalType::VARCHAR);
  names.push_back("mappings");
  return data;
}

std::unique_ptr<duckdb::FunctionData> EsFieldTypesBind(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  auto data = EsMappingBind(context, input, return_types, names);
  data->Cast<EsIndexBindData>().internal = true;
  return data;
}

void EsMappingExecute(duckdb::ClientContext& context,
                      duckdb::TableFunctionInput& input,
                      duckdb::DataChunk& output) {
  auto& state = input.global_state->Cast<EsOnceState>();
  if (state.done) {
    output.SetChildCardinality(0);
    return;
  }
  state.done = true;
  auto& data = input.bind_data->Cast<EsIndexBindData>();

  duckdb::CatalogEntryRetriever retriever{context, state.role};
  auto table = FindEsTable(duckdb::AclMode::NoRights, retriever, data.index);
  if (!table) {
    ThrowNoSuchIndex(data.index);
  }
  output.SetChildCardinality(1);
  SetString(output.data[0], 0, EsMappings(context, *table, data.internal));
}

std::unique_ptr<duckdb::FunctionData> EsCatIndicesBind(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput&,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  return_types.push_back(duckdb::LogicalType::VARCHAR);
  names.push_back("index");
  return_types.push_back(duckdb::LogicalType::BIGINT);
  names.push_back("docs_count");
  return std::make_unique<duckdb::TableFunctionData>();
}

struct EsCatIndicesState final : duckdb::GlobalTableFunctionState {
  std::vector<std::pair<std::string, uint64_t>> rows;
  size_t offset = 0;
  bool loaded = false;
  duckdb::RoleAccess role;

  static std::unique_ptr<duckdb::GlobalTableFunctionState> Init(
    duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
    auto state = std::make_unique<EsCatIndicesState>();
    state->role = duckdb::Role(context, input.bound_role);
    return state;
  }
};

void EsCatIndicesExecute(duckdb::ClientContext& context,
                         duckdb::TableFunctionInput& input,
                         duckdb::DataChunk& output) {
  auto& state = input.global_state->Cast<EsCatIndicesState>();
  if (!state.loaded) {
    state.loaded = true;
    // Collect-then-resolve: reading a table's indexes opens the schema's
    // index set from inside the relation set's own walk.
    std::vector<std::reference_wrapper<duckdb::TableCatalogEntry>> tables;
    if (auto schema = EsSchema(context)) {
      duckdb::Catalog::ScanListedEntries(
        duckdb::CatalogEntryRetriever{context, state.role}, *schema,
        duckdb::CatalogType::TABLE_ENTRY, [&](duckdb::CatalogEntry& entry) {
          if (entry.type == duckdb::CatalogType::TABLE_ENTRY) {
            tables.emplace_back(entry.Cast<duckdb::TableCatalogEntry>());
          }
        });
    }
    irs::containers::ReserveMore(state.rows, tables.size());
    for (auto table : tables) {
      uint64_t docs_count = 0;
      bool first = true;
      VisitInvertedIndexes(context, table.get(),
                           [&](catalog::InvertedIndexEntry& index) {
                             if (!first) {
                               return;
                             }
                             first = false;
                             if (const auto& storage = index.SearchStore();
                                 storage && storage->HasVersions()) {
                               docs_count = storage->LiveDocs();
                             }
                           });
      state.rows.emplace_back(table.get().name.GetIdentifierName(), docs_count);
    }
    absl::c_sort(state.rows);
  }

  const auto n =
    std::min<size_t>(STANDARD_VECTOR_SIZE, state.rows.size() - state.offset);
  auto* counts = duckdb::FlatVector::GetDataMutable<int64_t>(output.data[1]);
  for (size_t i = 0; i < n; ++i) {
    const auto& [index, docs_count] = state.rows[state.offset + i];
    SetString(output.data[0], i, index);
    counts[i] = static_cast<int64_t>(docs_count);
  }
  state.offset += n;
  output.SetChildCardinality(n);
}

struct EsRefreshBindData final : duckdb::TableFunctionData {
  std::string index;
  EsIndicesOptions options;
};

void EsRefreshExecute(duckdb::ClientContext& context,
                      duckdb::TableFunctionInput& input,
                      duckdb::DataChunk& output) {
  auto& state = input.global_state->Cast<EsOnceState>();
  if (state.done) {
    output.SetChildCardinality(0);
    return;
  }
  state.done = true;
  auto& data = input.bind_data->Cast<EsRefreshBindData>();
  duckdb::CatalogEntryRetriever retriever{context, state.role};
  if (!data.index.empty() &&
      !FindEsTable(duckdb::AclMode::Maintain, retriever, data.index)) {
    for (const auto& index :
         ResolveEsIndices(retriever, data.index, data.options)) {
      duckdb::Check<duckdb::AclMode::Maintain>(context, state.role, index.table)
        .Require();
    }
  }
  output.SetChildCardinality(1);
  duckdb::FlatVector::GetDataMutable<bool>(output.data[0])[0] = true;
}

std::unique_ptr<duckdb::FunctionData> EsRefreshBind(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  catalog::ThrowIfReadOnly(
    duckdb::Catalog::GetCatalog(
      context, duckdb::DatabaseManager::GetDefaultDatabase(context)),
    "es_refresh");
  auto data = std::make_unique<EsRefreshBindData>();
  if (!input.inputs[0].IsNull()) {
    data->index = input.inputs[0].GetValue<std::string>();
  }
  data->options = EsIndicesOptions::Read(std::span{input.inputs}.subspan(1));
  return_types.push_back(duckdb::LogicalType::BOOLEAN);
  names.push_back("acknowledged");
  return data;
}

}  // namespace

std::string EsMappings(duckdb::ClientContext& context,
                       duckdb::TableCatalogEntry& table, bool internal) {
  const auto inverted_columns = InvertedColumns(context, table);
  sdb::utils::JsonBuilder sb;
  sb.StartObject();
  const EsAnalyzers analyzers{table};
  if (internal && IsOldEsIndex(table)) {
    sb.AppendRaw(R"("old":true)");
  }
  if (const auto tag = table.tags.find(kEsDynamicTag);
      tag == table.tags.end() || !tag->second.empty()) {
    if (sb.View().size() > 1) {
      sb.Comma();
    }
    sb.AppendRaw(R"("dynamic":)");
    sb.AppendQuoted(tag == table.tags.end() ? "false" : tag->second);
  }
  static constexpr auto kParameters =
    std::to_array<std::pair<std::string_view, std::string_view>>({
      {R"("_meta":)", kEsMetaTag},
      {R"("date_detection":)", kEsDateDetectionTag},
      {R"("dynamic_templates":)", kEsTemplatesTag},
    });
  for (const auto& [parameter, name] : kParameters) {
    if (const auto tag = table.tags.find(name); tag != table.tags.end()) {
      if (sb.View().size() > 1) {
        sb.Comma();
      }
      sb.AppendRaw(parameter);
      sb.AppendRaw(tag->second);
    }
  }
  bool first = true;
  const auto start_field = [&](std::string_view name) {
    if (!first || sb.View().size() > 1) {
      sb.Comma();
    }
    if (std::exchange(first, false)) {
      sb.AppendRaw(R"("properties":{)");
    }
    sb.AppendQuoted(name);
  };
  for (const auto& [tag, name] : table.tags) {
    if (absl::StartsWith(tag, kEsDisabledTag)) {
      start_field(name);
      sb.AppendRaw(R"(:{"type":"object","enabled":false})");
    }
  }
  for (const auto& column : table.GetColumns().Logical()) {
    const auto name = column.Name().GetIdentifierName();
    if (name == kEsIdColumn || name == kEsSourceColumn) {
      continue;
    }
    const auto es_type = LogicalToEsType(
      column.Type(), inverted_columns.contains(TableColumnId(column)));
    if (es_type.empty()) {
      continue;
    }
    start_field(name);
    sb.AppendRaw(R"(:{"type":")");
    sb.AppendRaw(es_type);
    sb.AppendRaw('"');
    if (const auto analyzer = EsTag(column, kEsAnalyzerTag);
        !analyzer.empty()) {
      sb.AppendRaw(R"(,"analyzer":)");
      sb.AppendQuoted(analyzer);
    }
    if (internal && es_type == "text") {
      sb.AppendRaw(R"(,"dictionary":)");
      sb.AppendQuoted(std::string_view{analyzers.DictionaryOf(
        name, {.analyzer = std::string{EsTag(column, kEsAnalyzerTag)}})});
    }
    if (const auto format = EsTag(column, kEsFormatTag); !format.empty()) {
      sb.AppendRaw(R"(,"format":)");
      sb.AppendQuoted(format);
    }
    if (const auto limit = EsTag(column, kEsIgnoreAboveTag); !limit.empty()) {
      sb.AppendRaw(R"(,"ignore_above":)");
      sb.AppendRaw(limit);
    }
    if (const auto meta = EsTag(column, kEsMetaTag); !meta.empty()) {
      sb.AppendRaw(R"(,"meta":)");
      sb.AppendRaw(meta);
    }
    if (!EsTag(column, kEsStoreTag).empty()) {
      sb.AppendRaw(R"(,"store":true)");
    }
    std::string_view separator = R"(,"fields":{)";
    for (const auto& [tag, ignore_above] : column.Tags()) {
      std::string_view sub = tag;
      if (!absl::ConsumePrefix(&sub, kEsFieldsTag)) {
        continue;
      }
      sb.AppendRaw(std::exchange(separator, ","));
      sb.AppendQuoted(sub);
      sb.AppendRaw(R"(:{"type":"keyword")");
      if (!ignore_above.empty()) {
        sb.AppendRaw(R"(,"ignore_above":)");
        sb.AppendRaw(ignore_above);
      }
      sb.EndObject();
    }
    sb.AppendRaw(separator == "," ? "}}" : "}");
  }
  sb.AppendRaw(first ? "}" : "}}");
  return std::string{sb.View()};
}

void CreateEsIndex(duckdb::ClientContext& context,
                   const duckdb::RoleAccess& role, std::string_view index,
                   const EsTypeMapping& mapping) {
  ValidateIndexName(index);
  // Through the database's own catalog: CREATE SCHEMA and CREATE TABLE are
  // duckdb's operations, and serenedb's are the same ones.
  auto& db_catalog = duckdb::Catalog::GetCatalog(
    context, duckdb::DatabaseManager::GetDefaultDatabase(context));
  auto binder = duckdb::Binder::CreateBinder(context);
  binder->BindAsFunctionBody(role);
  if (!EsSchema(context)) {
    binder->EntryRetriever().GetEntry(
      duckdb::AclMode::Create,
      duckdb::EntryLookupInfo{duckdb::CatalogType::DATABASE_ENTRY,
                              duckdb::QualifiedName{db_catalog.GetName()}},
      duckdb::OnEntryNotFound::RETURN_NULL);
    duckdb::CreateSchemaInfo info;
    info.SetSchema(duckdb::Identifier{kEsSchema});
    info.on_conflict = duckdb::OnCreateConflict::IGNORE_ON_CONFLICT;
    db_catalog.AssignOwner(context, info.permissions,
                           duckdb::CatalogType::SCHEMA_ENTRY, nullptr,
                           binder->CreationOwner(info, db_catalog));
    db_catalog.CreateSchema(db_catalog.GetCatalogTransaction(context), info);
  }
  auto options = std::make_unique<duckdb::CreateTableInfo>();
  options->SetTableName(duckdb::Identifier{index});
  options->SetSchema(duckdb::Identifier{kEsSchema});
  options->on_conflict = duckdb::OnCreateConflict::IGNORE_ON_CONFLICT;
  options->columns.SetCaseSensitive(db_catalog.IsCaseSensitive());
  options->tags[std::string{kEsDynamicTag}] = mapping.dynamic.value_or("");
  const EsAnalyzers analyzers{mapping.analyzers};
  analyzers.Store(options->tags);
  CheckEsTemplates(mapping, analyzers);
  for (const auto& [tag, value] : mapping.tags) {
    options->tags[std::string{tag}] = value;
  }
  std::vector<TextColumn> text_columns;

  auto add_column = [&](std::string_view name, duckdb::LogicalType type) {
    options->columns.AddColumn(
      duckdb::ColumnDefinition{duckdb::Identifier{name}, std::move(type)});
  };

  add_column(kEsIdColumn, duckdb::LogicalType::VARCHAR);
  options->constraints.emplace_back(std::make_unique<duckdb::UniqueConstraint>(
    std::vector<duckdb::Identifier>{duckdb::Identifier{kEsIdColumn}},
    /*is_primary_key=*/true));
  for (const auto& [name, field] : mapping.properties) {
    ValidateEsFieldName(index, name);
    if (field.type == kEsDisabledType) {
      options->tags[absl::StrCat(kEsDisabledTag, options->tags.size())] = name;
      continue;
    }
    options->columns.AddColumn(
      FieldColumn(name, field, analyzers.NameOf(field)));
    if (field.type == "text") {
      text_columns.emplace_back(name, analyzers.DictionaryOf(name, field));
    }
  }
  add_column(kEsSourceColumn, duckdb::LogicalType::VARCHAR);

  auto bound = binder->BindCreateTableInfo(std::move(options));
  binder->RequirePlacement(db_catalog, bound->Base(), nullptr);
  auto table = db_catalog.CreateTable(context, *bound);
  if (!table) {
    duckdb::CatalogEntryRetriever retriever{context, role};
    if (FindEsAlias(retriever, index)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_NAME),
        ERR_MSG("Invalid index name [", index, "], already exists as alias"));
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_TABLE),
                    ERR_MSG("index [", index, "] already exists"));
  }

  if (!text_columns.empty()) {
    IndexTextColumns(context, table->Cast<duckdb::TableCatalogEntry>(),
                     text_columns);
  }
}

void AddEsFields(duckdb::ClientContext& context, const duckdb::RoleAccess& role,
                 std::string_view index, const EsTypeMapping& mapping) {
  duckdb::CatalogEntryRetriever retriever{context, role};
  auto table = FindEsTable(duckdb::AclMode::NoRights, retriever, index);
  if (!table) {
    ThrowNoSuchIndex(index);
  }
  auto& db_catalog = table->ParentCatalog();
  catalog::ThrowIfReadOnly(db_catalog, "a mapping change");
  duckdb::Check<duckdb::AclMode::Own>(context, role, *table).Require();

  const auto inverted = InvertedColumns(context, *table);
  const auto disabled = EsDisabledFields(*table);
  const EsAnalyzers analyzers{*table};
  const bool old_index = IsOldEsIndex(*table);
  std::unique_ptr<duckdb::CreateInfo> changed;
  const auto definition = [&]() -> duckdb::CreateTableInfo& {
    if (!changed) {
      changed = table->GetInfo();
    }
    return changed->Cast<duckdb::CreateTableInfo>();
  };
  std::vector<duckdb::ColumnDefinition> added;
  std::vector<TextColumn> text_columns;
  for (const auto& [name, field] : mapping.properties) {
    ValidateEsFieldName(index, name);
    const duckdb::Identifier column_name{name};
    const bool mapped = table->ColumnExists(column_name);
    const bool was_disabled = disabled.contains(name);
    const bool disable = field.type == kEsDisabledType;
    if (disable ? mapped : was_disabled) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("can't merge a non object mapping [", name,
                              "] with an object mapping"));
    }
    if (disable) {
      if (!was_disabled) {
        auto& tags = definition().tags;
        tags[absl::StrCat(kEsDisabledTag, tags.size())] = name;
      }
      continue;
    }
    if (!mapped) {
      added.push_back(FieldColumn(name, field, analyzers.NameOf(field)));
      if (field.type == "text") {
        text_columns.emplace_back(name, analyzers.DictionaryOf(name, field));
      }
      continue;
    }
    const auto& column = table->GetColumn(column_name);
    const auto type =
      LogicalToEsType(column.Type(), inverted.contains(TableColumnId(column)));
    if (type != field.type) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("mapper [", name, "] cannot be changed from type [", type,
                "] to [", field.type, "]"));
    }
    const auto keep = [&](std::string_view parameter, std::string_view tag,
                          std::string_view value) {
      if (EsTag(column, tag) != value) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("Mapper for [", name,
                  "] conflicts with existing mapper: Cannot update parameter [",
                  parameter, "]"));
      }
    };
    // An old index accepted other formats, and `store`, without remembering
    // them.
    if (!old_index || field.format == kEsSlashDateFormat ||
        !EsTag(column, kEsFormatTag).empty()) {
      keep("format", kEsFormatTag, field.format);
    }
    if (!old_index) {
      keep("store", kEsStoreTag, field.store ? "true" : "");
    }
    if (type == "text") {
      analyzers.DictionaryOf(name, field);
      keep("analyzer", kEsAnalyzerTag, analyzers.NameOf(field));
    }
    const auto set = [&](std::string tag, const std::string& value) {
      const auto& tags = column.Tags();
      const auto it = tags.find(tag);
      if (it != tags.end() && it->first != tag) {
        RefuseEsMapping(absl::StrCat("field [", name,
                                     "] already has a subfield that differs "
                                     "only in case from a new one"));
      }
      if (it == tags.end() || it->second != value) {
        definition()
          .columns.GetColumnMutable(column_name)
          .TagsMutable()[std::move(tag)] = value;
      }
    };
    for (const auto& [sub, ignore_above] : field.fields) {
      set(absl::StrCat(kEsFieldsTag, sub), ignore_above);
    }
    if (field.ignore_above != EsTag(column, kEsIgnoreAboveTag)) {
      set(std::string{kEsIgnoreAboveTag}, field.ignore_above);
    }
    if (field.meta != EsTag(column, kEsMetaTag)) {
      set(std::string{kEsMetaTag}, field.meta);
    }
  }
  if (mapping.dynamic) {
    const auto tag = table->tags.find(kEsDynamicTag);
    if (tag == table->tags.end() || tag->second != *mapping.dynamic) {
      definition().tags[std::string{kEsDynamicTag}] = *mapping.dynamic;
    }
  }
  CheckEsTemplates(mapping, analyzers);
  for (const auto& [name, value] : mapping.tags) {
    const auto tag = table->tags.find(name);
    if (tag == table->tags.end() || tag->second != value) {
      definition().tags[std::string{name}] = value;
    }
  }
  if (changed) {
    duckdb::ReplaceDefinitionInfo replace{std::move(changed)};
    db_catalog.Alter(context, replace);
  }
  const duckdb::AlterEntryData target{
    duckdb::QualifiedName{db_catalog.GetName(), duckdb::Identifier{kEsSchema},
                          duckdb::Identifier{index}},
    duckdb::OnEntryNotFound::THROW_EXCEPTION};
  for (auto& column : added) {
    duckdb::AddColumnInfo alter{target, std::move(column), false, {}};
    db_catalog.Alter(context, alter);
  }
  if (!text_columns.empty()) {
    IndexTextColumns(context,
                     *FindEsTable(duckdb::AclMode::NoRights, retriever, index),
                     text_columns);
  }
}

void RegisterEsIndexFunctions(duckdb::BuiltinFunctions& loader) {
  const auto kVarchar = duckdb::LogicalType::VARCHAR;
  const auto kBoolean = duckdb::LogicalType::BOOLEAN;

  loader.AddFunction(duckdb::TableFunction{"es_create_index",
                                           {kVarchar, kVarchar},
                                           EsCreateIndexExecute,
                                           EsAcknowledgedBind,
                                           EsOnceState::Init});
  loader.AddFunction(duckdb::TableFunction{"es_drop_index",
                                           {kVarchar},
                                           EsDropIndexExecute,
                                           EsAcknowledgedBind,
                                           EsOnceState::Init});
  loader.AddFunction(duckdb::TableFunction{"es_mapping",
                                           {kVarchar},
                                           EsMappingExecute,
                                           EsMappingBind,
                                           EsOnceState::Init});
  // What a search needs to know of the mapping, for the HTTP handlers.
  loader.AddFunction(duckdb::TableFunction{"sdb_es_field_types",
                                           {kVarchar},
                                           EsMappingExecute,
                                           EsFieldTypesBind,
                                           EsOnceState::Init});
  loader.AddFunction(duckdb::TableFunction{"es_cat_indices",
                                           {},
                                           EsCatIndicesExecute,
                                           EsCatIndicesBind,
                                           EsCatIndicesState::Init});
  for (auto arguments : {std::vector<duckdb::LogicalType>{kVarchar},
                         std::vector<duckdb::LogicalType>{
                           kVarchar, kBoolean, kBoolean, kBoolean}}) {
    loader.AddFunction(duckdb::TableFunction{"es_refresh", std::move(arguments),
                                             EsRefreshExecute, EsRefreshBind,
                                             EsOnceState::Init});
  }
}

}  // namespace sdb::connector
