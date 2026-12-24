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

#include "connector/functions/es.h"

#include <absl/algorithm/container.h>
#include <absl/base/call_once.h>
#include <absl/functional/function_ref.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <fast_float/fast_float.h>
#include <simdjson.h>
#include <simdutf.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstring>
#include <exception>
#include <iresearch/catalog/catalog.hpp>
#include <iresearch/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry_retriever.hpp>
#include <iresearch/catalog/permissions.hpp>
#include <iresearch/common/enums/database_modification_type.hpp>
#include <iresearch/common/enums/statement_type.hpp>
#include <iresearch/common/text_parse.hpp>
#include <iresearch/common/types/date.hpp>
#include <iresearch/common/types/interval.hpp>
#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/common/types/uuid.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/main/database_manager.hpp>
#include <iresearch/parser/constraints/unique_constraint.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/operator_expression.hpp>
#include <iresearch/parser/parsed_data/create_index_info.hpp>
#include <iresearch/parser/parsed_data/create_schema_info.hpp>
#include <iresearch/parser/parsed_data/create_table_info.hpp>
#include <iresearch/parser/parsed_data/create_tokenizer_info.hpp>
#include <iresearch/parser/parsed_data/drop_info.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/parsed_data/bound_create_table_info.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/serializer.hpp>
#include <limits>
#include <map>
#include <string_view>

#include "catalog/catalog.h"
#include "catalog/entry/inverted_index.h"
#include "catalog/entry/search_table.h"
#include "connector/column_id.h"
#include "connector/common.h"
#include "connector/inverted_index_bind.h"
#include "pg/connection_context.h"
#include "search/store.h"
#include "server/utils/simdjson_sink.h"

namespace sdb::connector {
namespace {

constexpr std::string_view kEsSchema = "es";
constexpr std::string_view kIdColumn = "_id";
constexpr std::string_view kSourceColumn = "_source";
// The analyzer behind every text property, mimicking ES's standard analyzer
// (tokenize + lowercase, no stemming); frequency/position/norm make phrase
// queries and scoring possible. Created lazily in the es schema.
constexpr std::string_view kTextTokenizer = "standard";

duckdb::optional_ptr<duckdb::SchemaCatalogEntry> EsSchema(
  duckdb::ClientContext& context) {
  auto& db_catalog = duckdb::Catalog::GetCatalog(
    context, duckdb::DatabaseManager::GetDefaultDatabase(context));
  return db_catalog.GetSchema(context, duckdb::Identifier{kEsSchema},
                              duckdb::OnEntryNotFound::RETURN_NULL);
}

duckdb::optional_ptr<duckdb::TableCatalogEntry> FindEsTable(
  duckdb::AclMode use, duckdb::CatalogEntryRetriever& retriever,
  std::string_view index) {
  auto entry = retriever.GetEntry(
    use,
    duckdb::EntryLookupInfo{
      duckdb::CatalogType::TABLE_ENTRY,
      duckdb::QualifiedName{
        duckdb::DatabaseManager::GetDefaultDatabase(retriever.GetContext()),
        duckdb::Identifier{kEsSchema}, duckdb::Identifier{index}}},
    duckdb::OnEntryNotFound::RETURN_NULL);
  if (!entry || entry->type != duckdb::CatalogType::TABLE_ENTRY) {
    return nullptr;
  }
  return &entry->Cast<duckdb::TableCatalogEntry>();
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

// Field names mirror the wire JSON (boost.pfr name matching in ReadObject);
// unknown request fields are skipped, matching ES leniency. std::map keeps
// the column order deterministic and alphabetical, which is also the order
// ES reports mappings in.
struct FieldMapping {
  std::string type;
};

struct TypeMapping {
  std::map<std::string, FieldMapping> properties;
};

struct CreateIndexRequest {
  TypeMapping mappings;
};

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

void ValidateFieldName(std::string_view index, std::string_view name) {
  // Leading '_' collides with ES metadata fields (_id, _source); '.' means an
  // object field path, which the flat column model doesn't support yet.
  if (name.empty() || name.front() == '_' ||
      name.find('.') != std::string_view::npos) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                    ERR_MSG("Failed to parse mapping: invalid field name [",
                            name, "] for index [", index, "]"));
  }
}

duckdb::LogicalType EsTypeToLogical(std::string_view index,
                                    std::string_view field,
                                    std::string_view es_type) {
  if (es_type == "keyword" || es_type == "text") {
    return duckdb::LogicalType::VARCHAR;
  }
  if (es_type == "long") {
    return duckdb::LogicalType::BIGINT;
  }
  if (es_type == "integer") {
    return duckdb::LogicalType::INTEGER;
  }
  if (es_type == "double") {
    return duckdb::LogicalType::DOUBLE;
  }
  if (es_type == "float") {
    return duckdb::LogicalType::FLOAT;
  }
  if (es_type == "boolean") {
    return duckdb::LogicalType::BOOLEAN;
  }
  if (es_type == "date") {
    return duckdb::LogicalType::TIMESTAMP;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
    ERR_MSG("Failed to parse mapping: No handler for type [", es_type,
            "] declared on field [", field, "] for index [", index, "]"));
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

CreateIndexRequest ParseCreateIndexBody(std::string_view index,
                                        std::string_view body) {
  CreateIndexRequest request;
  if (body.empty()) {
    return request;
  }
  utils::JsonParser json;
  if (const auto ec = json.Parse(body); ec != simdjson::SUCCESS) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                    ERR_MSG("Failed to parse mapping for index [", index,
                            "]: ", simdjson::error_message(ec)));
  }
  try {
    utils::JsonSource source{json.Document()};
    irs::utils::ReadObject(source, request);
  } catch (const std::exception& e) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("Failed to parse mapping for index [", index, "]: ", e.what()));
  }
  return request;
}

struct EsIndexBindData final : duckdb::TableFunctionData {
  std::string index;
  std::string body;
};

struct EsOnceState final : duckdb::GlobalTableFunctionState {
  duckdb::RoleAccess role;
  bool done = false;

  static std::unique_ptr<duckdb::GlobalTableFunctionState> Init(
    duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
    auto state = std::make_unique<EsOnceState>();
    state->role = duckdb::Role(context, input.bound_role);
    return state;
  }
};

std::unique_ptr<duckdb::FunctionData> BindIndexArgs(
  duckdb::TableFunctionBindInput& input) {
  auto data = std::make_unique<EsIndexBindData>();
  if (input.inputs[0].IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("index name cannot be NULL"));
  }
  data->index = input.inputs[0].GetValue<std::string>();
  if (input.inputs.size() >= 2 && !input.inputs[1].IsNull()) {
    data->body = input.inputs[1].GetValue<std::string>();
  }
  return data;
}

std::unique_ptr<duckdb::FunctionData> EsAcknowledgedBind(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  auto data = BindIndexArgs(input);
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

// The backfill-free tail of CREATE INDEX ... USING inverted: the table was
// created in the same call and is empty, so after StartTasks the first
// commit only seals the meta payload.
void CreateTextIndex(duckdb::ClientContext& context,
                     duckdb::TableCatalogEntry& table,
                     std::span<const std::string_view> text_columns) {
  {
    duckdb::CreateTokenizerInfo tokenizer;
    tokenizer.SetQualifiedName(
      duckdb::QualifiedName{duckdb::Identifier{}, duckdb::Identifier{kEsSchema},
                            duckdb::Identifier{kTextTokenizer}});
    tokenizer.on_conflict = duckdb::OnCreateConflict::IGNORE_ON_CONFLICT;
    tokenizer.definition =
      "split_text(case := 'lower') | "
      "normalize_tokens('en_US.UTF-8', accent := false)";
    tokenizer.options["frequency"] = duckdb::Value::BOOLEAN(true);
    tokenizer.options["position"] = duckdb::Value::BOOLEAN(true);
    tokenizer.options["norm"] = duckdb::Value::BOOLEAN(true);
    tokenizer.permissions.owner = table.permissions.owner;
    duckdb::Catalog::GetCatalog(
      context, duckdb::DatabaseManager::GetDefaultDatabase(context))
      .CreateTokenizer(context, tokenizer);
  }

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
  for (const auto name : text_columns) {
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
    info.column_opclasses.emplace_back(kTextTokenizer);
    info.column_opclass_options.emplace_back(std::nullopt);
  }
  catalog::BindInvertedIndexOptions(context, info.options, false, false);
  auto& schema = table.ParentSchema(context);
  auto dict = ResolveOpclassTokenizer(context, schema, kTextTokenizer);
  SDB_ASSERT(dict);
  info.dependencies.AddDependency(*dict);
  const auto& storage = table.Cast<catalog::SearchTableEntry>().Storage();
  storage->ClaimLayout(context, table.name.GetIdentifierName(),
                       search::TableChange::Layout);
  auto entry = schema.CreateIndex(
    schema.ParentCatalog().GetCatalogTransaction(context), info, table);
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

  ValidateIndexName(data.index);
  auto request = ParseCreateIndexBody(data.index, data.body);

  // Through the database's own catalog: CREATE SCHEMA and CREATE TABLE are
  // duckdb's operations, and serenedb's are the same ones.
  auto& db_catalog = duckdb::Catalog::GetCatalog(
    context, duckdb::DatabaseManager::GetDefaultDatabase(context));
  auto binder = duckdb::Binder::CreateBinder(context);
  binder->BindAsFunctionBody(state.role);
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
  options->SetTableName(duckdb::Identifier{data.index});
  options->SetSchema(duckdb::Identifier{kEsSchema});
  options->on_conflict = duckdb::OnCreateConflict::IGNORE_ON_CONFLICT;
  std::vector<std::string_view> text_columns;

  auto add_column = [&](std::string_view name, duckdb::LogicalType type) {
    options->columns.AddColumn(
      duckdb::ColumnDefinition{duckdb::Identifier{name}, std::move(type)});
  };

  add_column(kIdColumn, duckdb::LogicalType::VARCHAR);
  options->constraints.emplace_back(std::make_unique<duckdb::UniqueConstraint>(
    std::vector<duckdb::Identifier>{duckdb::Identifier{kIdColumn}},
    /*is_primary_key=*/true));
  for (const auto& [field, mapping] : request.mappings.properties) {
    ValidateFieldName(data.index, field);
    add_column(field, EsTypeToLogical(data.index, field, mapping.type));
    if (mapping.type == "text") {
      text_columns.push_back(field);
    }
  }
  add_column(kSourceColumn, duckdb::LogicalType::VARCHAR);

  auto bound = binder->BindCreateTableInfo(std::move(options));
  binder->RequirePlacement(db_catalog, bound->Base(), nullptr);
  auto table = db_catalog.CreateTable(context, *bound);
  if (!table) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_TABLE),
                    ERR_MSG("index [", data.index, "] already exists"));
  }

  if (!text_columns.empty()) {
    CreateTextIndex(context, table->Cast<duckdb::TableCatalogEntry>(),
                    text_columns);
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
  if (!table || table->type != duckdb::CatalogType::TABLE_ENTRY) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_TABLE),
                    ERR_MSG("no such index [", data.index, "]"));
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
  auto data = BindIndexArgs(input);
  return_types.push_back(duckdb::LogicalType::VARCHAR);
  names.push_back("mappings");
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
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_TABLE),
                    ERR_MSG("no such index [", data.index, "]"));
  }

  irs::containers::FlatHashSet<ColumnId> inverted_columns;
  VisitInvertedIndexes(
    context, *table, [&](catalog::InvertedIndexEntry& index) {
      for (const auto id : index.column_ids) {
        inverted_columns.insert(
          TableColumnId(table->GetColumn(duckdb::LogicalIndex{id})));
      }
    });

  sdb::utils::JsonBuilder sb;
  sb.AppendRaw(R"({"properties":{)");
  bool first = true;
  for (const auto& column : table->GetColumns().Logical()) {
    const auto name = column.Name().GetIdentifierName();
    if (name == kIdColumn || name == kSourceColumn) {
      continue;
    }
    const auto es_type = LogicalToEsType(
      column.Type(), inverted_columns.contains(TableColumnId(column)));
    if (es_type.empty()) {
      continue;
    }
    if (!first) {
      sb.Comma();
    }
    first = false;
    sb.AppendQuoted(name);
    sb.AppendRaw(R"(:{"type":")");
    sb.AppendRaw(es_type);
    sb.AppendRaw(R"("})");
  }
  sb.AppendRaw("}}");

  output.SetChildCardinality(1);
  duckdb::FlatVector::GetDataMutable<duckdb::string_t>(output.data[0])[0] =
    duckdb::StringVector::AddString(output.data[0], sb.View());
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
  auto* indexes =
    duckdb::FlatVector::GetDataMutable<duckdb::string_t>(output.data[0]);
  auto* counts = duckdb::FlatVector::GetDataMutable<int64_t>(output.data[1]);
  for (size_t i = 0; i < n; ++i) {
    const auto& [index, docs_count] = state.rows[state.offset + i];
    indexes[i] = duckdb::StringVector::AddString(output.data[0], index);
    counts[i] = static_cast<int64_t>(docs_count);
  }
  state.offset += n;
  output.SetChildCardinality(n);
}

// ES caps _id at 512 bytes; the empty string is rejected the same way.
void ValidateDocId(std::string_view id) {
  if (id.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("if _id is specified it must not be empty"));
  }
  if (id.size() > 512) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("id [", id,
                            "] is too long, must be no longer "
                            "than 512 bytes but was: ",
                            id.size()));
  }
}

struct EsWriteBindData final : duckdb::TableFunctionData {
  std::string index;
  std::string id;
  std::string body;
  size_t body_size = 0;
  bool from_side_channel = false;
  irs::containers::FlatHashMap<std::string, size_t> field_columns;
  size_t id_column = 0;
  size_t source_column = 0;
};

// The function's output schema IS the target table's schema, so the handler's
// `INSERT INTO "es"."<index>" SELECT * FROM es_*(...)` lines up by position.
std::unique_ptr<EsWriteBindData> BindWriteTarget(
  duckdb::ClientContext& context, duckdb::optional_ptr<duckdb::Binder> binder,
  std::string index, std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  auto data = std::make_unique<EsWriteBindData>();
  data->index = std::move(index);

  duckdb::CatalogEntryRetriever own{context};
  auto table =
    FindEsTable(duckdb::AclMode::NoRights,
                binder ? binder->EntryRetriever() : own, data->index);
  if (!table) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_TABLE),
                    ERR_MSG("no such index [", data->index, "]"));
  }
  irs::containers::ReserveMore(return_types,
                               table->GetColumns().LogicalColumnCount());
  irs::containers::ReserveMore(names, table->GetColumns().LogicalColumnCount());
  size_t i = 0;
  for (const auto& column : table->GetColumns().Logical()) {
    const auto name = column.Name().GetIdentifierName();
    return_types.push_back(column.Type());
    names.emplace_back(name);
    if (name == kIdColumn) {
      data->id_column = i;
    } else if (name == kSourceColumn) {
      data->source_column = i;
    } else {
      data->field_columns.emplace(name, i);
    }
    ++i;
  }
  return data;
}

std::unique_ptr<EsWriteBindData> BindWriteTarget(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  const auto& index_arg = input.inputs[0];
  if (index_arg.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("index name cannot be NULL"));
  }
  return BindWriteTarget(context, input.binder,
                         index_arg.GetValue<std::string>(), return_types,
                         names);
}

[[noreturn]] void ThrowFieldParseError(std::string_view index,
                                       std::string_view field,
                                       std::string_view expected) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                  ERR_MSG("failed to parse field [", field, "] for index [",
                          index, "]: expected ", expected));
}

// A document field, read exactly once. An ondemand value cannot be re-read:
// every get_string() unescapes into the parser's string buffer again, so
// asking twice walks it off the end.
struct FieldValue {
  simdjson::ondemand::json_type type{};
  // Set when type is string; the only unescape of this value.
  std::string_view text;
};

FieldValue ReadFieldValue(simdjson::ondemand::value& value,
                          std::string_view index, std::string_view field) {
  FieldValue out;
  if (value.type().get(out.type) != simdjson::SUCCESS) {
    ThrowFieldParseError(index, field, "a JSON value");
  }
  if (out.type == simdjson::ondemand::json_type::string &&
      value.get_string().get(out.text) != simdjson::SUCCESS) {
    ThrowFieldParseError(index, field, "a string");
  }
  return out;
}

template<typename T>
bool ParseText(std::string_view text, T& out) {
  return duckdb::TextParse::Number<duckdb::TextForm::DuckDBStrict>(
           text.data(), text.size(), text.data() + text.size(), '.', out)
    .Ok();
}

// ES default coercion: numeric fields accept JSON strings ("42") and
// truncate floating points; real corpora (e.g. rally's pmc) depend on it.
int64_t CoerceInt64(simdjson::ondemand::value& value, const FieldValue& read,
                    std::string_view index, std::string_view field,
                    std::string_view expected) {
  double d = 0;
  if (read.type == simdjson::ondemand::json_type::number) {
    // One scan of the number, whichever of the three shapes it turns out to be.
    simdjson::ondemand::number parsed;
    if (value.get_number().get(parsed) != simdjson::SUCCESS ||
        parsed.is_uint64()) {
      ThrowFieldParseError(index, field, expected);
    }
    if (parsed.is_int64()) {
      return parsed.get_int64();
    }
    d = parsed.get_double();
  } else if (read.type == simdjson::ondemand::json_type::string) {
    if (int64_t v = 0; ParseText(read.text, v)) {
      return v;
    }
    if (read.text.find_first_of(".eE") == std::string_view::npos ||
        !ParseText(read.text, d)) {
      ThrowFieldParseError(index, field, expected);
    }
  } else {
    ThrowFieldParseError(index, field, "an integer");
  }
  if (!(d >= -0x1p63 && d < 0x1p63)) {
    ThrowFieldParseError(index, field, expected);
  }
  return static_cast<int64_t>(d);
}

double CoerceDouble(simdjson::ondemand::value& value, const FieldValue& read,
                    std::string_view index, std::string_view field) {
  if (read.type == simdjson::ondemand::json_type::number) {
    if (double v = 0; value.get_double().get(v) == simdjson::SUCCESS) {
      return v;
    }
  } else if (read.type == simdjson::ondemand::json_type::string) {
    if (double v = 0; ParseText(read.text, v)) {
      return v;
    }
  }
  ThrowFieldParseError(index, field, "a number");
}

constexpr std::string_view kDateShape = "0000-00-00T00:00:00";
constexpr std::string_view kDateStart = "0000-01-01T00:00:00";
constexpr int64_t kFirstDateYear = 1000;
constexpr int64_t kLastDateYear = 9999;

size_t DateShapeSize(std::string_view text) {
  const auto size = std::min(text.size(), kDateShape.size());
  size_t given = 0;
  while (given < size &&
         (kDateShape[given] == '0' ? absl::ascii_isdigit(text[given])
                                   : text[given] == kDateShape[given])) {
    ++given;
  }
  return given;
}

duckdb::interval_t DateStep(size_t given, std::string_view rest) {
  using duckdb::Interval;
  constexpr std::string_view kMs = ".000";
  switch (given) {
    case std::string_view{"0000"}.size():
    case std::string_view{"0000-00"}.size():
      return {.days = rest.empty() ? 1 : 0};
    case std::string_view{"0000-00-00"}.size():
      return {.days = rest.starts_with(' ') ? 0 : 1};
    case std::string_view{"0000-00-00T"}.size():
      return {.days = 1};
    case std::string_view{"0000-00-00T00"}.size():
      return {.micros = Interval::MICROS_PER_HOUR};
    case std::string_view{"0000-00-00T00:00"}.size():
      return {.micros = Interval::MICROS_PER_MINUTE};
    case kDateShape.size():
      if (!rest.starts_with('.')) {
        return {.micros = Interval::MICROS_PER_SEC};
      }
      return {.micros = rest.size() <= kMs.size() ||
                            !absl::ascii_isdigit(rest[kMs.size()])
                          ? Interval::MICROS_PER_MSEC
                          : 1};
    default:
      return {};
  }
}

duckdb::timestamp_t LastOfStep(duckdb::timestamp_t first,
                               duckdb::interval_t step) {
  return first.IsFinite()
           ? duckdb::timestamp_t{duckdb::Interval::Add(first, step).value - 1}
           : first;
}

bool ReadInstant(std::string_view text, duckdb::timestamp_t& out) {
  bool has_offset = false;
  duckdb::string_t zone{nullptr, 0};
  return duckdb::Timestamp::TryConvertTimestampTZ(
           text.data(), text.size(), out, /*use_offset=*/true, has_offset,
           zone) == duckdb::TimestampCastResult::SUCCESS &&
         zone.GetSize() == 0;
}

bool ReadDocDate(std::string_view text, duckdb::timestamp_t& out) {
  if (ReadInstant(text, out)) [[likely]] {
    return true;
  }
  const auto date = EsDateFromText(text);
  if (!date) {
    return false;
  }
  out = date->first;
  return true;
}

// false = the value reduces to NULL.
bool WriteDocField(duckdb::Vector& vec, duckdb::idx_t row,
                   simdjson::ondemand::value value, std::string_view index,
                   std::string_view field) {
  using JsonType = simdjson::ondemand::json_type;
  const auto read = ReadFieldValue(value, index, field);
  const auto id = vec.GetType().id();

  if (id != duckdb::LogicalTypeId::VARCHAR &&
      id != duckdb::LogicalTypeId::BOOLEAN && read.type == JsonType::string &&
      read.text.empty()) {
    return false;
  }

  switch (id) {
    case duckdb::LogicalTypeId::VARCHAR: {
      if (read.type != JsonType::string) {
        ThrowFieldParseError(index, field, "a string");
      }
      duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec)[row] =
        duckdb::StringVector::AddString(vec, read.text.data(),
                                        read.text.size());
      return true;
    }
    case duckdb::LogicalTypeId::BIGINT: {
      duckdb::FlatVector::GetDataMutable<int64_t>(vec)[row] =
        CoerceInt64(value, read, index, field, "a 64-bit integer");
      return true;
    }
    case duckdb::LogicalTypeId::INTEGER: {
      constexpr std::string_view kExpected = "a 32-bit integer";
      const int64_t v = CoerceInt64(value, read, index, field, kExpected);
      if (v < std::numeric_limits<int32_t>::min() ||
          v > std::numeric_limits<int32_t>::max()) {
        ThrowFieldParseError(index, field, kExpected);
      }
      duckdb::FlatVector::GetDataMutable<int32_t>(vec)[row] =
        static_cast<int32_t>(v);
      return true;
    }
    case duckdb::LogicalTypeId::DOUBLE: {
      duckdb::FlatVector::GetDataMutable<double>(vec)[row] =
        CoerceDouble(value, read, index, field);
      return true;
    }
    case duckdb::LogicalTypeId::FLOAT: {
      duckdb::FlatVector::GetDataMutable<float>(vec)[row] =
        static_cast<float>(CoerceDouble(value, read, index, field));
      return true;
    }
    case duckdb::LogicalTypeId::BOOLEAN: {
      if (read.type == JsonType::boolean) {
        bool v = false;
        if (value.get_bool().get(v) != simdjson::SUCCESS) {
          ThrowFieldParseError(index, field, "a boolean");
        }
        duckdb::FlatVector::GetDataMutable<bool>(vec)[row] = v;
        return true;
      }
      if (read.type == JsonType::string &&
          (read.text == "true" || read.text == "false" || read.text.empty())) {
        duckdb::FlatVector::GetDataMutable<bool>(vec)[row] =
          read.text == "true";
        return true;
      }
      ThrowFieldParseError(index, field, "a boolean");
    }
    case duckdb::LogicalTypeId::TIMESTAMP: {
      // ES default date leniency: ISO-8601 (offsets applied, named zones
      // rejected) or epoch milliseconds.
      duckdb::timestamp_t ts;
      if (read.type == JsonType::number) {
        int64_t ms = 0;
        if (value.get_int64().get(ms) != simdjson::SUCCESS) {
          ThrowFieldParseError(index, field, "epoch milliseconds");
        }
        ts = ms >= kFirstDateYear && ms <= kLastDateYear
               ? duckdb::Timestamp::FromDatetime(
                   duckdb::Date::FromDate(static_cast<int32_t>(ms), 1, 1),
                   duckdb::dtime_t{0})
               : duckdb::Timestamp::FromEpochMsPossiblyInfinite(ms);
      } else if (read.type != JsonType::string || !ReadDocDate(read.text, ts)) {
        ThrowFieldParseError(index, field,
                             "an ISO-8601 date or epoch milliseconds");
      }
      duckdb::FlatVector::GetDataMutable<duckdb::timestamp_t>(vec)[row] = ts;
      return true;
    }
    default:
      ThrowFieldParseError(index, field, "a supported type");
  }
}

void WriteDocRow(const EsWriteBindData& bind, simdjson::ondemand::document& doc,
                 std::string_view id, std::string_view source,
                 duckdb::DataChunk& output, duckdb::idx_t row) {
  auto& id_vec = output.data[bind.id_column];
  duckdb::FlatVector::GetDataMutable<duckdb::string_t>(id_vec)[row] =
    duckdb::StringVector::AddString(id_vec, id.data(), id.size());
  auto& source_vec = output.data[bind.source_column];
  duckdb::FlatVector::GetDataMutable<duckdb::string_t>(source_vec)[row] =
    duckdb::StringVector::AddString(source_vec, source.data(), source.size());

  // Unmapped-in-doc columns stay NULL; matched fields flip back to valid.
  for (const auto& [name, column] : bind.field_columns) {
    duckdb::FlatVector::ValidityMutable(output.data[column]).SetInvalid(row);
  }

  simdjson::ondemand::object object;
  if (doc.get_object().get(object) != simdjson::SUCCESS) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("document for index [", bind.index, "] must be a JSON object"));
  }
  for (auto field : object) {
    std::string_view key;
    if (field.unescaped_key().get(key) != simdjson::SUCCESS) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
        ERR_MSG("malformed document for index [", bind.index, "]"));
    }
    const auto it = bind.field_columns.find(key);
    if (it == bind.field_columns.end()) {
      continue;  // unmapped field: lives only in _source
    }
    simdjson::ondemand::value value;
    if (field.value().get(value) != simdjson::SUCCESS) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
        ERR_MSG("malformed document for index [", bind.index, "]"));
    }
    if (bool is_null = false;
        value.is_null().get(is_null) == simdjson::SUCCESS && is_null) {
      continue;
    }
    if (WriteDocField(output.data[it->second], row, value, bind.index, key)) {
      duckdb::FlatVector::ValidityMutable(output.data[it->second])
        .SetValid(row);
    }
  }
  // Trailing content would make the stored _source invalid JSON (and corrupt
  // the GET _doc envelope it gets embedded into verbatim).
  if (!doc.at_end()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("document for index [", bind.index, "] has trailing content"));
  }
}

// --- es_doc(index, id, body): one document as one row ----------------------

std::unique_ptr<duckdb::FunctionData> EsDocBind(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  auto data = BindWriteTarget(context, input, return_types, names);
  if (input.inputs[1].IsNull() || input.inputs[2].IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("es_doc id and body cannot be NULL"));
  }
  data->id = input.inputs[1].GetValue<std::string>();
  data->body = input.inputs[2].GetValue<std::string>();
  ValidateDocId(data->id);
  if (data->body.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("request body is required"));
  }
  data->body_size = data->body.size();
  data->body.resize(data->body_size + simdjson::SIMDJSON_PADDING);
  return data;
}

void EsDocExecute(duckdb::ClientContext& context,
                  duckdb::TableFunctionInput& input,
                  duckdb::DataChunk& output) {
  auto& state = input.global_state->Cast<EsOnceState>();
  if (state.done) {
    output.SetChildCardinality(0);
    return;
  }
  state.done = true;
  auto& data = input.bind_data->Cast<EsWriteBindData>();

  utils::JsonParser json;
  if (const auto ec =
        json.Parse({data.body.data(), data.body_size}, data.body.size());
      ec != simdjson::SUCCESS) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                    ERR_MSG("failed to parse document for index [", data.index,
                            "]: ", simdjson::error_message(ec)));
  }
  WriteDocRow(data, json.Document(), data.id,
              {data.body.data(), data.body_size}, output, 0);
  output.SetChildCardinality(1);
}

// --- es_bulk(index, ndjson): action/document line pairs as rows ------------

inline constexpr size_t kBulkChunkBytes = 256 << 10;
inline constexpr size_t kMaxActionLookahead = 64;

std::string_view NextBulkLine(std::string_view body, size_t& pos) {
  const size_t start = pos;
  const size_t nl = body.find('\n', start);
  size_t end = body.size();
  if (nl == std::string_view::npos) {
    pos = body.size();
  } else {
    end = nl;
    pos = nl + 1;
  }
  auto out = body.substr(start, end - start);
  if (!out.empty() && out.back() == '\r') {
    out.remove_suffix(1);
  }
  return out;
}

size_t NextLineStart(std::string_view body, size_t pos) {
  const size_t nl = body.find('\n', pos);
  return nl == std::string_view::npos ? body.size() : nl + 1;
}

size_t LineNumber(std::string_view body, size_t pos) {
  return 1 + static_cast<size_t>(
               std::count(body.begin(), body.begin() + pos, '\n'));
}

bool ParseInPlace(utils::JsonParser& json, std::string_view line,
                  const char* limit) {
  return json.Parse(line, static_cast<size_t>(limit - line.data())) ==
         simdjson::SUCCESS;
}

bool LooksLikeAction(utils::JsonParser& json, std::string_view line,
                     const char* limit) {
  simdjson::ondemand::object object;
  if (!ParseInPlace(json, line, limit) ||
      json.Document().get_object().get(object) != simdjson::SUCCESS) {
    return false;
  }
  for (auto field : object) {
    std::string_view key;
    if (field.unescaped_key().get(key) != simdjson::SUCCESS ||
        (key != "index" && key != "create" && key != "update" &&
         key != "delete")) {
      return false;
    }
    simdjson::ondemand::object params;
    return field.value().get_object().get(params) == simdjson::SUCCESS;
  }
  return false;
}

class EarliestFailure {
 public:
  void Resize(size_t chunks) { _errors.resize(chunks); }

  void Join() noexcept { _workers.fetch_add(1, std::memory_order_acquire); }

  bool Before(size_t chunk) const noexcept {
    return chunk < _earliest.load(std::memory_order_relaxed);
  }

  void Record(size_t chunk, std::exception_ptr error) noexcept {
    _errors[chunk] = std::move(error);
    auto earliest = _earliest.load(std::memory_order_relaxed);
    while (chunk < earliest && !_earliest.compare_exchange_weak(
                                 earliest, chunk, std::memory_order_relaxed)) {
    }
  }

  bool Leave() noexcept {
    return _workers.fetch_sub(1, std::memory_order_acq_rel) == 1;
  }

  size_t Earliest() const noexcept {
    return _earliest.load(std::memory_order_relaxed);
  }

  void Rethrow() {
    const auto earliest = Earliest();
    if (earliest < _errors.size() &&
        !_rethrown.exchange(true, std::memory_order_relaxed)) {
      std::rethrow_exception(_errors[earliest]);
    }
  }

 private:
  std::vector<std::exception_ptr> _errors;
  std::atomic<size_t> _workers{0};
  std::atomic<size_t> _earliest{std::numeric_limits<size_t>::max()};
  std::atomic<bool> _rethrown{false};
};

struct EsBulkState final : duckdb::GlobalTableFunctionState {
  std::string_view body;
  const char* limit = nullptr;
  std::vector<std::vector<EsBulkItem>>* items = nullptr;
  size_t chunks = 0;
  std::atomic<size_t> next{0};
  std::vector<size_t> starts;
  std::vector<size_t> ends;
  EarliestFailure failure;
  absl::once_flag lines_once;
  std::vector<size_t> chunk_lines;

  duckdb::idx_t MaxThreads() const final {
    return std::clamp<size_t>(body.size() / kInsertBytesPerWorker, 1, chunks);
  }

  size_t LinesBefore(size_t pos) {
    absl::call_once(lines_once, [&] {
      chunk_lines.resize(chunks);
      size_t lines = 0;
      for (size_t chunk = 0; chunk < chunks; ++chunk) {
        chunk_lines[chunk] = lines;
        const size_t lo = chunk * kBulkChunkBytes;
        const size_t hi = std::min(body.size(), lo + kBulkChunkBytes);
        lines += static_cast<size_t>(
          std::count(body.begin() + lo, body.begin() + hi, '\n'));
      }
    });
    const size_t chunk = pos / kBulkChunkBytes;
    return chunk_lines[chunk] +
           static_cast<size_t>(std::count(
             body.begin() + chunk * kBulkChunkBytes, body.begin() + pos, '\n'));
  }

  static std::unique_ptr<duckdb::GlobalTableFunctionState> Init(
    duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
    const auto& data = input.bind_data->Cast<EsWriteBindData>();
    auto state = std::make_unique<EsBulkState>();
    state->body = {data.body.data(), data.body_size};
    state->limit = data.body.data() + data.body.size();
    if (data.from_side_channel) {
      const auto* request =
        ConnectionContext::Get(context).GetSideChannel<const EsBulkInput>();
      if (!request) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("es_bulk_source can only be called by the "
                                "Elasticsearch _bulk endpoint"));
      }
      state->body = request->body;
      state->limit = request->body.data() + request->capacity;
      state->items = request->items;
    }
    if (state->body.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("no requests added"));
    }
    SDB_ASSERT(state->limit >= state->body.data() + state->body.size() +
                                 simdjson::SIMDJSON_PADDING);
    state->chunks =
      (state->body.size() + kBulkChunkBytes - 1) / kBulkChunkBytes;
    state->starts.resize(state->chunks);
    state->ends.resize(state->chunks);
    state->failure.Resize(state->chunks);
    if (state->items) {
      state->items->assign(state->chunks, {});
    }
    return state;
  }
};

size_t FirstEntryStart(EsBulkState& state, size_t lo, utils::JsonParser& json) {
  const auto body = state.body;
  if (lo == 0) {
    return 0;
  }
  const size_t first = body[lo - 1] == '\n' ? lo : NextLineStart(body, lo);
  if (first >= body.size()) {
    return body.size();
  }
  size_t pos = first;
  for (size_t line = 0; line < kMaxActionLookahead; ++line) {
    if (pos >= body.size()) {
      return (line - 1) % 2 == 1 ? first : NextLineStart(body, first);
    }
    if (!LooksLikeAction(json, NextBulkLine(body, pos), state.limit)) {
      return line % 2 == 1 ? first : NextLineStart(body, first);
    }
  }
  return state.LinesBefore(first) % 2 == 0 ? first : NextLineStart(body, first);
}

struct EsBulkLocalState final : duckdb::LocalTableFunctionState {
  size_t chunk = 0;
  size_t pos = 0;
  size_t end = 0;
  std::vector<EsBulkItem>* items = nullptr;
  utils::JsonParser action_json;
  utils::JsonParser doc_json;
  std::array<char, kEsDocIdSize> generated_id{};
  bool active = false;
  bool joined = false;

  static std::unique_ptr<duckdb::LocalTableFunctionState> Init(
    duckdb::ExecutionContext&, duckdb::TableFunctionInitInput&,
    duckdb::GlobalTableFunctionState*) {
    return std::make_unique<EsBulkLocalState>();
  }
};

duckdb::OperatorPartitionData EsBulkPartitionData(
  duckdb::ClientContext&, duckdb::TableFunctionGetPartitionInput& input) {
  if (input.partition_info.RequiresPartitionColumns()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("es_bulk: partition columns are not supported"));
  }
  return duckdb::OperatorPartitionData{
    input.local_state->Cast<EsBulkLocalState>().chunk};
}

[[noreturn]] void ThrowMalformedAction(size_t line, std::string_view detail) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("Malformed action/metadata line [", line, "]: ", detail));
}

std::unique_ptr<duckdb::FunctionData> EsBulkBind(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  auto data = BindWriteTarget(context, input, return_types, names);
  if (input.inputs[1].IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("es_bulk body cannot be NULL"));
  }
  data->body = input.inputs[1].GetValue<std::string>();
  if (data->body.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("no requests added"));
  }
  data->body_size = data->body.size();
  data->body.resize(data->body_size + simdjson::SIMDJSON_PADDING);
  if (EsBulkIsParallel(data->body_size)) {
    input.table_function.get_partition_data = EsBulkPartitionData;
  }
  return data;
}

std::unique_ptr<duckdb::FunctionData> EsBulkSourceBind(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  auto data = BindWriteTarget(context, input, return_types, names);
  data->from_side_channel = true;
  if (input.inputs.size() > 1 && input.inputs[1].GetValue<bool>()) {
    input.table_function.get_partition_data = EsBulkPartitionData;
  }
  return data;
}

void WriteBulkPair(EsBulkLocalState& local, const EsWriteBindData& data,
                   const EsBulkState& state, duckdb::DataChunk& output,
                   duckdb::idx_t row) {
  const auto body = state.body;
  const size_t action_pos = local.pos;
  const auto action_line = NextBulkLine(body, local.pos);
  const auto malformed = [&](std::string_view detail) {
    ThrowMalformedAction(LineNumber(body, action_pos), detail);
  };
  simdjson::ondemand::object action;
  if (!ParseInPlace(local.action_json, action_line, state.limit) ||
      local.action_json.Document().get_object().get(action) !=
        simdjson::SUCCESS) {
    malformed("expected a JSON object");
  }

  std::string_view op;
  std::string_view id;
  std::string_view id_token;
  for (auto field : action) {
    std::string_view key;
    if (field.unescaped_key().get(key) != simdjson::SUCCESS || !op.empty()) {
      malformed("expected a single action");
    }
    if (key == "index") {
      op = "index";
    } else if (key == "create") {
      op = "create";
    } else {
      malformed(
        absl::StrCat("expected one of [create, index] but found [", key, "]"));
    }
    simdjson::ondemand::object params;
    if (field.value().get_object().get(params) != simdjson::SUCCESS) {
      malformed("expected an object value");
    }
    for (auto param : params) {
      std::string_view param_key;
      if (param.unescaped_key().get(param_key) != simdjson::SUCCESS) {
        malformed("malformed parameters");
      }
      if (param_key == "_id") {
        simdjson::ondemand::value value;
        if (param.value().get(value) != simdjson::SUCCESS) {
          malformed("_id must be a string");
        }
        id_token = value.raw_json_token();
        if (value.get_string().get(id) != simdjson::SUCCESS) {
          malformed("_id must be a string");
        }
        id_token = id_token.substr(0, id_token.rfind('"') + 1);
        ValidateDocId(id);
      } else if (param_key == "_index") {
        std::string_view explicit_index;
        if (param.value().get_string().get(explicit_index) !=
              simdjson::SUCCESS ||
            explicit_index != data.index) {
          malformed(absl::StrCat("_index must match the request index [",
                                 data.index, "]"));
        }
      }
      // routing/version/pipeline/...: accepted and ignored.
    }
  }
  if (op.empty()) {
    malformed("expected FIELD_NAME");
  }

  if (local.pos >= body.size()) {
    ThrowMalformedAction(LineNumber(body, action_pos) + 1,
                         "document is missing");
  }
  const size_t doc_pos = local.pos;
  const auto doc_line = NextBulkLine(body, local.pos);
  if (!ParseInPlace(local.doc_json, doc_line, state.limit)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("failed to parse document on line [", LineNumber(body, doc_pos),
              "] for index [", data.index, "]"));
  }
  if (id.empty()) {
    id = GenerateEsDocId(local.generated_id);
  }
  WriteDocRow(data, local.doc_json.Document(), id, doc_line, output, row);

  if (auto* items = local.items) {
    auto& item = items->emplace_back();
    item.create = op == "create";
    if (id_token.empty()) {
      item.generated = local.generated_id;
    } else {
      item.id = id_token;
    }
  }
}

[[noreturn]] void ThrowFirstError(EsBulkLocalState& local,
                                  const EsWriteBindData& data,
                                  const EsBulkState& state, size_t pos,
                                  duckdb::DataChunk& output) {
  local.items = nullptr;
  local.pos = pos;
  while (local.pos < state.body.size()) {
    output.Reset();
    WriteBulkPair(local, data, state, output, 0);
  }
  ThrowMalformedAction(LineNumber(state.body, pos), "expected an action");
}

bool Claim(EsBulkState& state, EsBulkLocalState& local,
           const EsWriteBindData& data, duckdb::DataChunk& output) {
  if (!local.joined) {
    state.failure.Join();
    local.joined = true;
  }
  for (;;) {
    const size_t chunk = state.next.fetch_add(1, std::memory_order_relaxed);
    if (chunk >= state.chunks || !state.failure.Before(chunk)) {
      break;
    }
    const size_t lo = chunk * kBulkChunkBytes;
    local.chunk = chunk;
    local.end = std::min(state.body.size(), lo + kBulkChunkBytes);
    local.pos = FirstEntryStart(state, lo, local.action_json);
    state.starts[chunk] = local.pos;
    if (local.pos >= local.end) {
      state.ends[chunk] = local.pos;
      continue;
    }
    local.items = state.items ? &(*state.items)[chunk] : nullptr;
    local.active = true;
    return true;
  }
  local.joined = false;
  if (state.failure.Leave()) {
    const size_t earliest = std::min(state.failure.Earliest(), state.chunks);
    for (size_t chunk = 1; chunk < earliest; ++chunk) {
      if (state.ends[chunk - 1] != state.starts[chunk]) {
        ThrowFirstError(local, data, state, state.ends[chunk - 1], output);
      }
    }
    state.failure.Rethrow();
  }
  return false;
}

void EsBulkExecute(duckdb::ClientContext&, duckdb::TableFunctionInput& input,
                   duckdb::DataChunk& output) {
  auto& state = input.global_state->Cast<EsBulkState>();
  auto& local = input.local_state->Cast<EsBulkLocalState>();
  const auto& data = input.bind_data->Cast<EsWriteBindData>();

  if (local.active && !state.failure.Before(local.chunk)) {
    local.pos = local.end;
  }
  duckdb::idx_t row = 0;
  while (row < STANDARD_VECTOR_SIZE) {
    if (local.pos >= local.end) {
      if (local.active) {
        state.ends[local.chunk] = local.pos;
        local.active = false;
      }
      if (row != 0 || !Claim(state, local, data, output)) {
        break;
      }
      continue;
    }
    try {
      WriteBulkPair(local, data, state, output, row);
      ++row;
    } catch (...) {
      state.failure.Record(local.chunk, std::current_exception());
      local.pos = local.end;
    }
  }
  output.SetChildCardinality(row);
}

void EsRefreshExecute(duckdb::ClientContext& context,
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
  if (!data.index.empty() &&
      !FindEsTable(duckdb::AclMode::Maintain, retriever, data.index)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_TABLE),
                    ERR_MSG("no such index [", data.index, "]"));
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
  auto data = std::make_unique<EsIndexBindData>();
  if (!input.inputs[0].IsNull()) {
    data->index = input.inputs[0].GetValue<std::string>();
  }
  return_types.push_back(duckdb::LogicalType::BOOLEAN);
  names.push_back("acknowledged");
  return data;
}

}  // namespace

std::string_view GenerateEsDocId(std::array<char, kEsDocIdSize>& out) {
  // ES-style ids: 20 chars of unpadded base64url. 15 bytes from a v4 UUID
  // (the few fixed version bits are an acceptable entropy loss).
  const auto uuid = duckdb::UUID::GenerateRandomUUID();
  char bytes[15];
  std::memcpy(bytes, &uuid.lower, 8);
  std::memcpy(bytes + 8, &uuid.upper, 7);
  const size_t size = simdutf::binary_to_base64(bytes, sizeof bytes, out.data(),
                                                simdutf::base64_url);
  SDB_ASSERT(size == out.size());
  return {out.data(), size};
}

std::string GenerateEsDocId() {
  std::array<char, kEsDocIdSize> out;
  return std::string{GenerateEsDocId(out)};
}

bool EsBulkIsParallel(size_t body_size) noexcept {
  return body_size / kInsertBytesPerWorker >= 2;
}

std::optional<EsDate> EsDateFromEpochMs(int64_t ms) {
  using duckdb::Interval;
  int64_t micros = 0;
  if (!duckdb::Timestamp::TryFromEpochUnits(ms, Interval::MICROS_PER_MSEC,
                                            micros)) {
    return std::nullopt;
  }
  const duckdb::timestamp_t first{micros};
  return EsDate{first,
                LastOfStep(first, {.micros = Interval::MICROS_PER_MSEC})};
}

std::optional<EsDate> EsDateFromText(std::string_view text) {
  constexpr std::string_view kYear = "0000";
  const auto* const end = text.data() + text.size();
  int64_t ms = 0;
  const auto [ptr, ec] = fast_float::from_chars(text.data(), end, ms);
  if (ec == std::errc{} && ptr == end && text.size() != kYear.size()) {
    return EsDateFromEpochMs(ms);
  }
  const auto given = DateShapeSize(text);
  const auto rest = text.substr(given);
  const auto step = DateStep(given, rest);
  EsDate out;
  if (step != duckdb::interval_t{} &&
      ReadInstant(
        absl::StrCat(text.substr(0, given), kDateStart.substr(given), rest),
        out.first)) {
    out.last = LastOfStep(out.first, step);
    return out;
  }
  if (!ReadInstant(text, out.first)) {
    return std::nullopt;
  }
  out.last = out.first;
  return out;
}

void RegisterEsFunctions(duckdb::DatabaseInstance& db) {
  duckdb::BuiltinFunctions loader{db};
  const auto kVarchar = duckdb::LogicalType::VARCHAR;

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
  loader.AddFunction(duckdb::TableFunction{"es_cat_indices",
                                           {},
                                           EsCatIndicesExecute,
                                           EsCatIndicesBind,
                                           EsCatIndicesState::Init});
  loader.AddFunction(duckdb::TableFunction{"es_doc",
                                           {kVarchar, kVarchar, kVarchar},
                                           EsDocExecute,
                                           EsDocBind,
                                           EsOnceState::Init});
  duckdb::TableFunction bulk{"es_bulk",         {kVarchar, kVarchar},
                             EsBulkExecute,     EsBulkBind,
                             EsBulkState::Init, EsBulkLocalState::Init};
  loader.AddFunction(std::move(bulk));
  for (auto arguments : {std::vector<duckdb::LogicalType>{kVarchar},
                         std::vector<duckdb::LogicalType>{
                           kVarchar, duckdb::LogicalType::BOOLEAN}}) {
    loader.AddFunction(duckdb::TableFunction{
      "es_bulk_source", std::move(arguments), EsBulkExecute, EsBulkSourceBind,
      EsBulkState::Init, EsBulkLocalState::Init});
  }
  loader.AddFunction(duckdb::TableFunction{"es_refresh",
                                           {kVarchar},
                                           EsRefreshExecute,
                                           EsRefreshBind,
                                           EsOnceState::Init});
}

}  // namespace sdb::connector
