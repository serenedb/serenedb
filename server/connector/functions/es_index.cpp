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
#include <iresearch/utils/serializer.hpp>
#include <map>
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
#include "connector/functions/es_common.h"
#include "connector/inverted_index_bind.h"
#include "pg/connection_context.h"
#include "search/store.h"
#include "server/utils/simdjson_sink.h"

namespace sdb::connector {
namespace {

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

[[noreturn]] IRS_NO_INLINE void RefuseMapping(std::string_view what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                  ERR_MSG(what, " is not supported yet"));
}

bool IsStandardAnalyzer(simdjson::ondemand::value value) {
  std::string_view name;
  return value.get_string().get(name) == simdjson::SUCCESS &&
         (name == "standard" || name == "default");
}

bool ReadsEpochSeconds(simdjson::ondemand::value value) {
  std::string_view format;
  return value.get_string().get(format) == simdjson::SUCCESS &&
         absl::StrContains(format, "epoch_second");
}

// Parameters that change what a search finds; ignoring them would answer
// differently from Elasticsearch without an error.
void CheckFieldParameters(std::string_view field,
                          simdjson::ondemand::object mapping) {
  for (auto entry : mapping) {
    const std::string_view key = entry.unescaped_key();
    const bool refused = [&] {
      if (key == "analyzer" || key == "search_analyzer" ||
          key == "search_quote_analyzer") {
        return !IsStandardAnalyzer(entry.value());
      }
      if (key == "format") {
        return ReadsEpochSeconds(entry.value());
      }
      return key == "copy_to" || key == "fields" || key == "normalizer" ||
             key == "null_value";
    }();
    if (refused) {
      RefuseMapping(absl::StrCat("[", key, "] on field [", field, "]"));
    }
  }
}

void CheckSettings(simdjson::ondemand::object settings) {
  for (auto entry : settings) {
    std::string_view key = entry.unescaped_key();
    if (key == "index") {
      CheckSettings(entry.value().get_object());
      continue;
    }
    absl::ConsumePrefix(&key, "index.");
    if (absl::StartsWith(key, "analysis.analyzer.default.")) {
      RefuseMapping("a default analyzer");
    }
    if (key != "analysis") {
      continue;
    }
    for (auto part : entry.value().get_object()) {
      if (std::string_view{part.unescaped_key()} != "analyzer") {
        continue;
      }
      for (auto analyzer : part.value().get_object()) {
        if (std::string_view{analyzer.unescaped_key()} == "default") {
          RefuseMapping("a default analyzer");
        }
      }
    }
  }
}

void CheckMapping(simdjson::ondemand::object body) {
  for (auto section : body) {
    const std::string_view name = section.unescaped_key();
    if (name == "settings") {
      CheckSettings(section.value().get_object());
      continue;
    }
    if (name != "mappings") {
      continue;
    }
    for (auto part : section.value().get_object()) {
      if (std::string_view{part.unescaped_key()} != "properties") {
        continue;
      }
      for (auto property : part.value().get_object()) {
        const std::string field{std::string_view{property.unescaped_key()}};
        CheckFieldParameters(field, property.value().get_object());
      }
    }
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
    json.Document().rewind();
    CheckMapping(json.Document().get_object());
  } catch (const std::exception& e) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
      ERR_MSG("Failed to parse mapping for index [", index, "]: ", e.what()));
  }
  return request;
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

  add_column(kEsIdColumn, duckdb::LogicalType::VARCHAR);
  options->constraints.emplace_back(std::make_unique<duckdb::UniqueConstraint>(
    std::vector<duckdb::Identifier>{duckdb::Identifier{kEsIdColumn}},
    /*is_primary_key=*/true));
  for (const auto& [field, mapping] : request.mappings.properties) {
    ValidateFieldName(data.index, field);
    add_column(field, EsTypeToLogical(data.index, field, mapping.type));
    if (mapping.type == "text") {
      text_columns.push_back(field);
    }
  }
  add_column(kEsSourceColumn, duckdb::LogicalType::VARCHAR);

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
  auto data = BindEsIndexArgs(input);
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
    if (name == kEsIdColumn || name == kEsSourceColumn) {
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
  SetString(output.data[0], 0, sb.View());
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

void RegisterEsIndexFunctions(duckdb::BuiltinFunctions& loader) {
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
  loader.AddFunction(duckdb::TableFunction{"es_refresh",
                                           {kVarchar},
                                           EsRefreshExecute,
                                           EsRefreshBind,
                                           EsOnceState::Init});
}

}  // namespace sdb::connector
