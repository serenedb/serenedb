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
#include <absl/strings/str_split.h>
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
#include <iresearch/common/sql_identifier.hpp>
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
#include <iresearch/parser/parsed_expression_iterator.hpp>
#include <iresearch/parser/parser.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/expression_binder/index_binder.hpp>
#include <iresearch/planner/parsed_data/bound_create_table_info.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <memory>
#include <optional>
#include <set>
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
#include "connector/functions/es_similarity.h"
#include "connector/inverted_index_bind.h"
#include "pg/connection_context.h"
#include "query/config_variable_names.h"
#include "search/store.h"
#include "server/utils/simdjson_sink.h"

namespace sdb::connector {
namespace {

// What the inverted index gets of a field: the column, or `expression` over it.
// Without a dictionary a value is one term.
struct FieldKey {
  std::string_view column;
  std::string expression;
  std::string dictionary;
  // The other dictionaries that a search needs.
  std::vector<std::string> search_dictionaries;
};

std::string KeywordSql(std::string_view column, std::string_view limit) {
  return absl::StrCat(
    kEsKeywordFunction, "(",
    duckdb::SQLIdentifier::ToString(duckdb::Identifier{column}), ", ",
    limit.empty() ? kEsNoIgnoreAbove : limit, ")");
}

std::string TextSql(std::string_view column, std::string_view subfield) {
  return absl::StrCat(
    kEsTextFunction, "(",
    duckdb::SQLIdentifier::ToString(duckdb::Identifier{column}), ", ",
    duckdb::SQLString::ToString(subfield), ")");
}

// Only a term of text has the score that Elasticsearch gives to a boolean.
std::string BooleanSql(std::string_view column) {
  return absl::StrCat(
    "CAST(", duckdb::SQLIdentifier::ToString(duckdb::Identifier{column}),
    " AS text)");
}

// Of a `keyword`, empty = the column.
std::string KeywordKeySql(std::string_view column, const EsFieldMapping& field,
                          const EsAnalyzers& analyzers, bool subfield) {
  const auto normalization = analyzers.NormalizationOf(column, field);
  const auto limit = field.Get("ignore_above");
  if (!subfield && limit.empty() && normalization.empty()) {
    return {};
  }
  return EsNormalizedSql(
    subfield || !limit.empty()
      ? KeywordSql(column, limit)
      : duckdb::SQLIdentifier::ToString(duckdb::Identifier{column}),
    normalization);
}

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

// The fields that the inverted indexes over a table have.
class IndexedFields {
 public:
  IndexedFields(duckdb::ClientContext& context,
                duckdb::TableCatalogEntry& table) {
    VisitInvertedIndexes(
      context, table, [&](const catalog::InvertedIndexEntry& index) {
        const auto& keys = index.Config()->keys;
        for (size_t i = 0; i < keys.size(); ++i) {
          if (catalog::IsIncluded(index, i)) {
            continue;
          }
          const auto& expression = *index.parsed_expressions[i];
          if (irs::field_limits::valid(keys[i].column_id)) {
            _columns.try_emplace(keys[i].column_id, index.column_opclasses[i]);
          } else {
            _expressions.try_emplace(expression.ToString(),
                                     index.column_opclasses[i]);
          }
        }
      });
  }

  // The dictionary of the column, empty = whole values, nullopt = the column
  // isn't indexed.
  std::optional<std::string_view> Find(
    const duckdb::ColumnDefinition& column) const {
    const auto it = _columns.find(TableColumnId(column));
    return it == _columns.end() ? std::nullopt
                                : std::optional<std::string_view>{it->second};
  }

  std::optional<std::string_view> Find(const std::string& expression) const {
    const auto it = _expressions.find(expression);
    return it == _expressions.end()
             ? std::nullopt
             : std::optional<std::string_view>{it->second};
  }

  bool HasField(const duckdb::ColumnDefinition& column,
                const EsFieldMapping& field,
                const EsAnalyzers& analyzers) const {
    const std::string_view name = column.Name().GetIdentifierName();
    const auto expression = field.type == "boolean" ? BooleanSql(name)
                            : field.type == "keyword"
                              ? KeywordKeySql(name, field, analyzers, false)
                              : std::string{};
    return expression.empty() ? Find(column).has_value()
                              : Find(expression).has_value();
  }

 private:
  irs::containers::FlatHashMap<ColumnId, std::string_view> _columns;
  irs::containers::FlatHashMap<std::string, std::string_view> _expressions;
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

std::string_view EsTypeOf(const duckdb::ColumnDefinition& column,
                          const IndexedFields& indexed) {
  switch (column.Type().id()) {
    case duckdb::LogicalTypeId::VARCHAR: {
      const auto type = EsTag(column, kEsTypeTag);
      return !type.empty()                               ? type
             : indexed.Find(column).value_or("").empty() ? "keyword"
                                                         : "text";
    }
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
                                     const EsFieldMapping& field) {
  duckdb::ColumnDefinition column{duckdb::Identifier{name},
                                  EsTypeToLogical(name, field.type)};
  auto& tags = column.TagsMutable();
  for (const auto& [parameter, value] : field.parameters) {
    tags[absl::StrCat(kEsParameterTag, parameter)] = value;
  }
  for (const auto& [sub, mapping] : field.fields) {
    tags[absl::StrCat(kEsFieldsTag, sub)] = EsFieldJson(mapping);
  }
  if (field.type == "text" && !field.Indexed()) {
    tags[std::string{kEsTypeTag}] = field.type;
  }
  return column;
}

// `path` is the field or subfield, and `sql` what a subfield is indexed by.
void AddTextKey(std::string_view column, std::string_view path,
                const EsFieldMapping& mapping, std::string sql,
                const EsAnalyzers& analyzers, std::vector<FieldKey>& keys) {
  auto dictionaries = analyzers.DictionariesOf(path, mapping);
  if (!mapping.Indexed()) {
    return;
  }
  FieldKey key{.column = column,
               .expression = std::move(sql),
               .dictionary = std::move(dictionaries.index)};
  for (auto* dictionary : {&dictionaries.search, &dictionaries.quote}) {
    if (!dictionary->empty()) {
      key.search_dictionaries.push_back(std::move(*dictionary));
    }
  }
  keys.push_back(std::move(key));
}

void AddFieldKeys(std::string_view name, const EsFieldMapping& field,
                  const EsAnalyzers& analyzers, std::vector<FieldKey>& keys) {
  const auto keyword = [&](std::string sql, const EsFieldMapping& mapping) {
    if (mapping.Indexed() && absl::c_none_of(keys, [&](const FieldKey& key) {
          return key.expression == sql;
        })) {
      keys.push_back({.column = name, .expression = std::move(sql)});
    }
  };
  auto normalized = field.type == "keyword"
                      ? KeywordKeySql(name, field, analyzers, false)
                      : std::string{};
  if (field.type == "text") {
    AddTextKey(name, name, field, {}, analyzers, keys);
  } else if (!normalized.empty()) {
    keyword(std::move(normalized), field);
  } else if (field.Indexed()) {
    keys.push_back({.column = name,
                    .expression = field.type == "boolean" ? BooleanSql(name)
                                                          : std::string{}});
  }
  for (const auto& [sub, mapping] : field.fields) {
    if (mapping.type == "text") {
      AddTextKey(name, absl::StrCat(name, ".", sub), mapping,
                 TextSql(name, sub), analyzers, keys);
    } else {
      keyword(KeywordKeySql(name, mapping, analyzers, true), mapping);
    }
  }
}

EsTypeMapping ParseCreateIndexBody(std::string_view index,
                                   std::string_view body) {
  EsTypeMapping mapping;
  EsIndexSettings settings;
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
        settings = ReadEsSettings(value);
      } else if (key == "mappings") {
        mapping = ParseEsMapping(value.get_object());
      }
    }
  } catch (const simdjson::simdjson_error& error) {
    fail(error.what());
  }
  mapping.settings = std::move(settings);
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
void IndexFields(duckdb::ClientContext& context,
                 duckdb::TableCatalogEntry& table,
                 std::span<const FieldKey> keys) {
  const auto index_name =
    absl::StrCat(table.name.GetIdentifierName(), kEsTextIndexSuffix);
  duckdb::CreateIndexInfo info;
  info.SetSchema(duckdb::Identifier{kEsSchema});
  info.SetIndexName(duckdb::Identifier{index_name});
  info.table = table.name;
  info.index_type = catalog::kInvertedIndexTypeName;
  std::vector<duckdb::Identifier> names;
  std::vector<duckdb::LogicalType> types;
  std::vector<size_t> positions;
  irs::containers::ReserveMore(info.column_ids, keys.size());
  names.reserve(keys.size());
  types.reserve(keys.size());
  positions.reserve(keys.size());
  std::string_view previous;
  for (const auto& key : keys) {
    if (std::exchange(previous, key.column) != key.column) {
      const auto& column =
        table.GetColumns().GetColumn(duckdb::Identifier{key.column});
      info.column_ids.emplace_back(column.Logical().index);
      names.emplace_back(absl::StrCat(names.size()));
      types.push_back(column.Type());
    }
    positions.push_back(names.size() - 1);
  }
  // The binder ignores case in names, columns do not.
  auto binder = duckdb::Binder::CreateBinder(context);
  binder->bind_context.AddGenericBinding(duckdb::TableIndex{0}, table.name,
                                         names, types);
  duckdb::IndexBinder index_binder{*binder, context};
  std::vector<std::unique_ptr<duckdb::Expression>> bound_expressions;
  bound_expressions.reserve(keys.size());
  irs::containers::ReserveMore(info.column_opclass_options, keys.size());
  irs::containers::ReserveMore(info.column_opclasses, keys.size());
  irs::containers::ReserveMore(info.parsed_expressions, keys.size());
  auto& schema = table.ParentSchema(context);
  duckdb::LogicalDependencyList dictionaries;
  for (size_t i = 0; i < keys.size(); ++i) {
    const auto& [name, sql, dictionary, search_dictionaries] = keys[i];
    const auto depend = [&](std::string_view used) {
      CreateEsDictionary(context, used, table);
      auto entry = ResolveOpclassTokenizer(context, schema, used);
      SDB_ASSERT(entry);
      dictionaries.AddDependency(*entry);
    };
    if (!dictionary.empty()) {
      depend(dictionary);
    }
    absl::c_for_each(search_dictionaries, depend);
    std::unique_ptr<duckdb::ParsedExpression> expression;
    if (sql.empty()) {
      expression =
        std::make_unique<duckdb::ColumnRefExpression>(duckdb::Identifier{name});
    } else {
      expression = std::move(
        duckdb::Parser::GetBuiltinParser().ParseExpressionList(sql).front());
    }
    auto key = expression->Copy();
    duckdb::ParsedExpressionIterator::VisitExpressionMutable<
      duckdb::ColumnRefExpression>(
      *key, [&](duckdb::ColumnRefExpression& column) {
        column.ColumnNamesMutable() = {names[positions[i]]};
      });
    bound_expressions.emplace_back(index_binder.BindKey(key));
    info.parsed_expressions.emplace_back(std::move(expression));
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

// The parameters that a field keeps from its creation.
constexpr auto kEsFixedParameters = std::to_array<std::string_view>({
  "analyzer",
  "doc_values",
  "format",
  "index",
  "index_options",
  "index_phrases",
  "index_prefixes",
  "norms",
  "normalizer",
  "null_value",
  "position_increment_gap",
  "similarity",
  "store",
  "term_vector",
  "time_series_metric",
});

// What a search needs to know of a field beyond what the mapping shows.
void AppendInternal(sdb::utils::JsonBuilder& sb, std::string_view name,
                    const EsFieldMapping& field, bool indexed,
                    std::string_view dictionary, const EsAnalyzers& analyzers,
                    const EsSimilarities& similarities) {
  const auto append = [&](std::string_view key, std::string_view value) {
    if (!value.empty()) {
      sb.Comma();
      sb.AppendQuoted(key);
      sb.Colon();
      sb.AppendQuoted(value);
    }
  };
  if (indexed) {
    sb.AppendRaw(R"(,"indexed":true)");
    append("scorer", similarities.ScorerOf(name, field));
  }
  if (field.type == "text") {
    const auto dictionaries = analyzers.DictionariesOf(name, field);
    append("dictionary", dictionary);
    append("search_dictionary", dictionaries.search);
    append("quote_dictionary", dictionaries.quote);
  }
  append("normalization", analyzers.NormalizationOf(name, field));
}

}  // namespace

std::string EsMappings(duckdb::ClientContext& context,
                       duckdb::TableCatalogEntry& table, bool internal) {
  const IndexedFields indexed{context, table};
  const EsAnalyzers analyzers{table};
  const EsSimilarities similarities{table};
  sdb::utils::JsonBuilder sb;
  sb.StartObject();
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
  if (const auto window = table.tags.find(kEsMaxResultWindowTag);
      internal && window != table.tags.end()) {
    if (sb.View().size() > 1) {
      sb.Comma();
    }
    sb.AppendRaw(R"("max_result_window":)");
    sb.AppendRaw(window->second);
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
    const auto es_type = EsTypeOf(column, indexed);
    if (es_type.empty()) {
      continue;
    }
    start_field(name);
    sb.AppendRaw(R"(:{"type":")");
    sb.AppendRaw(es_type);
    sb.AppendRaw('"');
    const auto field = EsColumnMapping(column, es_type);
    for (const auto& [parameter, value] : field.parameters) {
      if (value != kEsNoIgnoreAbove) {
        AppendEsParameter(sb, parameter, value);
      }
    }
    if (es_type == "text" && field.Get("analyzer").empty() &&
        analyzers.HasDefaultSearch()) {
      AppendEsParameter(sb, "analyzer", "default");
    }
    const bool found = indexed.HasField(column, field, analyzers);
    // An ignore_above that changed leaves the field to its column.
    if (!found && field.Indexed() && field.Get("ignore_above").empty()) {
      sb.AppendRaw(R"(,"index":false)");
    }
    if (internal) {
      AppendInternal(sb, name, field, found, indexed.Find(column).value_or(""),
                     analyzers, similarities);
    }
    std::string_view separator = R"(,"fields":{)";
    for (const auto& [tag, value] : column.Tags()) {
      std::string_view sub = tag;
      if (!absl::ConsumePrefix(&sub, kEsFieldsTag)) {
        continue;
      }
      sb.AppendRaw(std::exchange(separator, ","));
      sb.AppendQuoted(sub);
      sb.Colon();
      sb.AppendRaw(value);
      if (internal) {
        const auto mapping = ParseEsField(name, value);
        const auto found =
          mapping.Indexed()
            ? indexed.Find(mapping.type == "text"
                             ? TextSql(name, sub)
                             : KeywordKeySql(name, mapping, analyzers, true))
            : std::nullopt;
        sb.Truncate(sb.View().size() - 1);
        AppendInternal(sb, name, mapping, found.has_value(), found.value_or(""),
                       analyzers, similarities);
        sb.EndObject();
      }
    }
    if (separator == ",") {
      sb.EndObject();
    }
    sb.EndObject();
  }
  sb.AppendRaw(first ? "}" : "}}");
  return std::string{sb.View()};
}

namespace {

// Returns the scorer of the field after checking its subfields.
std::string_view CheckScorers(std::string_view name,
                              const EsFieldMapping& field,
                              const EsSimilarities& similarities) {
  for (const auto& [sub, mapping] : field.fields) {
    similarities.ScorerOf(absl::StrCat(name, ".", sub), mapping);
  }
  return similarities.ScorerOf(name, field);
}

bool IgnoresMalformed(const EsTypeMapping& mapping) {
  return absl::c_any_of(mapping.properties, [](const auto& entry) {
    return entry.second.Get("ignore_malformed") == "true";
  });
}

duckdb::ColumnDefinition IgnoredColumn() {
  return {duckdb::Identifier{kEsIgnoredColumn},
          duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR)};
}

// `columns` and `tags` are those of the index once it has the mapping.
void CheckCopyTargets(std::string_view index, const EsTypeMapping& mapping,
                      const duckdb::ColumnList& columns, const EsTags& tags) {
  const auto refuse = [](auto... reason) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(reason...));
  };
  for (const auto& [name, field] : mapping.properties) {
    for (const auto& target : EsCopyTargets(field.Get("copy_to"))) {
      if (target == name) {
        RefuseEsMapping(absl::StrCat("[copy_to] on field [", name,
                                     "] is not supported yet: it names the "
                                     "field itself"));
      }
      if (absl::c_any_of(tags, [&](const auto& tag) {
            return tag.first.starts_with(kEsDisabledTag) &&
                   tag.second == target;
          })) {
        refuse("Cannot copy to field [", target,
               "] since it is mapped as an object");
      }
      const std::pair<std::string_view, std::string_view> path =
        absl::StrSplit(target, absl::MaxSplits('.', 1));
      const duckdb::Identifier column{path.first};
      if (!path.second.empty() && columns.ColumnExists(column) &&
          columns.GetColumn(column).Tags().contains(
            absl::StrCat(kEsFieldsTag, path.second))) {
        refuse("[copy_to] may not be used to copy to a multi-field: [", target,
               "]");
      }
      ValidateEsFieldName(index, target);
    }
  }
}

}  // namespace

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
  const EsAnalyzers analyzers{mapping.settings};
  analyzers.Store(options->tags);
  const EsSimilarities similarities{mapping.settings.similarities};
  similarities.Store(options->tags);
  CheckEsTemplates(mapping, analyzers, similarities);
  for (const auto& [tag, value] : mapping.settings.tags) {
    options->tags[tag] = value;
  }
  for (const auto& [tag, value] : mapping.tags) {
    options->tags[std::string{tag}] = value;
  }
  std::vector<FieldKey> keys;
  std::set<std::string> text_scorers;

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
    options->columns.AddColumn(FieldColumn(name, field));
    AddFieldKeys(name, field, analyzers, keys);
    const auto scorer = CheckScorers(name, field, similarities);
    if (field.type == "text" && field.Indexed()) {
      text_scorers.emplace(scorer);
    }
    for (const auto& [sub, mapping] : field.fields) {
      if (mapping.type == "text" && mapping.Indexed()) {
        text_scorers.emplace(similarities.ScorerOf(sub, mapping));
      }
    }
  }
  // Elasticsearch's default needs nothing stored to skip documents by.
  if (text_scorers.size() == 1 && !text_scorers.begin()->empty()) {
    options->options[std::string{kOptimizeTopKSetting}] =
      duckdb::ConstantExpression::FromValue(
        duckdb::Value{*text_scorers.begin()});
  }
  add_column(kEsSourceColumn, duckdb::LogicalType::VARCHAR);
  if (options->tags.contains(std::string{kEsIgnoreMalformedTag}) ||
      IgnoresMalformed(mapping)) {
    options->columns.AddColumn(IgnoredColumn());
  }
  CheckCopyTargets(index, mapping, options->columns, options->tags);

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

  if (!keys.empty()) {
    IndexFields(context, table->Cast<duckdb::TableCatalogEntry>(), keys);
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

  const IndexedFields indexed{context, *table};
  const auto disabled = EsDisabledFields(*table);
  const EsAnalyzers analyzers{*table};
  const EsSimilarities similarities{*table};
  std::unique_ptr<duckdb::CreateInfo> changed;
  const auto definition = [&]() -> duckdb::CreateTableInfo& {
    if (!changed) {
      changed = table->GetInfo();
    }
    return changed->Cast<duckdb::CreateTableInfo>();
  };
  std::vector<duckdb::ColumnDefinition> added;
  std::vector<FieldKey> keys;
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
      added.push_back(FieldColumn(name, field));
      AddFieldKeys(name, field, analyzers, keys);
      CheckScorers(name, field, similarities);
      continue;
    }
    const auto& column = table->GetColumn(column_name);
    const auto type = EsTypeOf(column, indexed);
    const auto keep_type = [](std::string_view path, std::string_view was,
                              std::string_view is) {
      if (was != is) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("mapper [", path, "] cannot be changed from type [", was,
                  "] to [", is, "]"));
      }
    };
    keep_type(name, type, field.type);
    const auto keep = [&](std::string_view path, std::string_view parameter,
                          const EsFieldMapping& existing,
                          const EsFieldMapping& given) {
      // Only the score of an array depends on these.
      if (given.type == "keyword" && parameter == "norms") {
        return;
      }
      const auto was =
        EsParameterValue(parameter, existing.type, existing.Get(parameter));
      const auto is =
        EsParameterValue(parameter, given.type, given.Get(parameter));
      if (parameter == "norms" && is == "false" && was != is) {
        RefuseEsMapping(absl::StrCat("[norms] on field [", path,
                                     "] is not supported yet: a field keeps "
                                     "the norms it was created with"));
      }
      if (was != is) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("Mapper for [", path,
                  "] conflicts with existing mapper: Cannot update parameter [",
                  parameter, "] from [",
                  absl::StripSuffix(absl::StripPrefix(was, "\""), "\""),
                  "] to [",
                  absl::StripSuffix(absl::StripPrefix(is, "\""), "\""), "]"));
      }
    };
    const auto create = [&](std::string_view path,
                            const EsFieldMapping& given) {
      const auto dictionaries = analyzers.DictionariesOf(path, given);
      for (const auto& dictionary : {dictionaries.search, dictionaries.quote}) {
        if (!dictionary.empty()) {
          CreateEsDictionary(context, dictionary, *table);
        }
      }
    };
    if (type == "text") {
      create(name, field);
    }
    CheckScorers(name, field, similarities);
    auto existing = EsColumnMapping(column, type);
    if (existing.Get("ignore_above").empty() &&
        !indexed.HasField(column, existing, analyzers)) {
      existing.parameters["index"] = "false";
    }
    for (const auto parameter : kEsFixedParameters) {
      if (parameter != "doc_values" || type != "text") {
        keep(name, parameter, existing, field);
      }
    }
    const auto set = [&](std::string tag, std::string value) {
      const auto& tags = column.Tags();
      const auto it = tags.find(tag);
      if (it != tags.end() && it->first != tag) {
        RefuseEsMapping(absl::StrCat("field [", name,
                                     "] already has a subfield that differs "
                                     "only in case from a new one"));
      }
      if (it == tags.end() ? !value.empty() : it->second != value) {
        auto& changed_tags =
          definition().columns.GetColumnMutable(column_name).TagsMutable();
        if (value.empty()) {
          changed_tags.erase(tag);
        } else {
          changed_tags[std::move(tag)] = std::move(value);
        }
      }
    };
    for (const auto& [sub, mapping] : field.fields) {
      analyzers.NormalizationOf(sub, mapping);
      auto tag = absl::StrCat(kEsFieldsTag, sub);
      const auto was = EsTag(column, tag);
      if (was.empty() && mapping.type == "text") {
        AddTextKey(name, absl::StrCat(name, ".", sub), mapping,
                   TextSql(name, sub), analyzers, keys);
      }
      if (!was.empty()) {
        const auto path = absl::StrCat(name, ".", sub);
        const auto existing = ParseEsField(path, was);
        keep_type(path, existing.type, mapping.type);
        if (mapping.type == "text") {
          create(path, mapping);
        }
        for (const auto parameter : kEsFixedParameters) {
          keep(path, parameter, existing, mapping);
        }
      }
      set(std::move(tag), EsFieldJson(mapping));
    }
    for (const std::string_view parameter :
         {"analyzer", "coerce", "copy_to", "doc_values",
          "eager_global_ordinals", "ignore_malformed", "meta", "norms",
          "search_analyzer", "search_quote_analyzer",
          "synthetic_source_keep"}) {
      set(absl::StrCat(kEsParameterTag, parameter),
          std::string{field.Get(parameter)});
    }
    const auto limit = field.Get("ignore_above");
    const bool limited = !EsTag(column, kEsIgnoreAboveTag).empty();
    set(std::string{kEsIgnoreAboveTag},
        std::string{limit.empty() && limited && !indexed.Find(column)
                      ? kEsNoIgnoreAbove
                      : limit});
  }
  if (mapping.dynamic) {
    const auto tag = table->tags.find(kEsDynamicTag);
    if (tag == table->tags.end() || tag->second != *mapping.dynamic) {
      definition().tags[std::string{kEsDynamicTag}] = *mapping.dynamic;
    }
  }
  CheckEsTemplates(mapping, analyzers, similarities);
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
  if (IgnoresMalformed(mapping) &&
      !table->ColumnExists(duckdb::Identifier{kEsIgnoredColumn})) {
    added.push_back(IgnoredColumn());
  }
  const duckdb::AlterEntryData target{
    duckdb::QualifiedName{db_catalog.GetName(), duckdb::Identifier{kEsSchema},
                          duckdb::Identifier{index}},
    duckdb::OnEntryNotFound::THROW_EXCEPTION};
  for (auto& column : added) {
    duckdb::AddColumnInfo alter{target, std::move(column), false, {}};
    db_catalog.Alter(context, alter);
  }
  auto& mapped = *FindEsTable(duckdb::AclMode::NoRights, retriever, index);
  CheckCopyTargets(index, mapping, mapped.GetColumns(), mapped.tags);
  if (!keys.empty()) {
    IndexFields(context, mapped, keys);
  }
}

void SetEsSettings(duckdb::ClientContext& context,
                   const duckdb::RoleAccess& role, std::string_view index,
                   std::string_view body, bool preserve) {
  duckdb::CatalogEntryRetriever retriever{context, role};
  auto table = FindEsTable(duckdb::AclMode::NoRights, retriever, index);
  if (!table) {
    ThrowNoSuchIndex(index);
  }
  auto& db_catalog = table->ParentCatalog();
  catalog::ThrowIfReadOnly(db_catalog, "a settings change");
  duckdb::Check<duckdb::AclMode::Own>(context, role, *table).Require();
  auto changed = table->GetInfo();
  UpdateEsSettings(index, body, preserve, changed->tags);
  duckdb::ReplaceDefinitionInfo replace{std::move(changed)};
  db_catalog.Alter(context, replace);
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
