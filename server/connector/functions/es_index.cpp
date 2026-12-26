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
#include <absl/strings/str_cat.h>
#include <simdjson.h>

#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/table/listing_function.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/parsed_data/create_dictionary_info.hpp>
#include <iresearch/parser/parsed_data/create_index_info.hpp>
#include <iresearch/parser/parsed_data/create_schema_info.hpp>
#include <iresearch/parser/parsed_data/create_table_info.hpp>
#include <iresearch/parser/parsed_data/drop_info.hpp>
#include <iresearch/parser/parser.hpp>
#include <iresearch/parser/statement/create_statement.hpp>
#include <iresearch/parser/statement/drop_statement.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/binder/statement/ddl.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/serializer.hpp>
#include <map>
#include <optional>
#include <string_view>

#include "catalog/definition.hpp"
#include "catalog/lookup.hpp"
#include "catalog/relation.hpp"
#include "catalog/rights.hpp"
#include "catalog/view.hpp"
#include "connector/functions/es.hpp"
#include "connector/functions/es_common.hpp"
#include "connector/table_columns.hpp"
#include "pg/catalog/utils/lookup.hpp"
#include "search/index_form.hpp"
#include "search/store.hpp"
#include "server/utils/simdjson_sink.hpp"

namespace sdb::connector {
namespace {

using duckdb::Col;

// The analyzer behind every text property, mimicking ES's standard analyzer
// (tokenize + lowercase, no stemming); frequency/position/norm make phrase
// queries and scoring possible. Created lazily in the es schema.
constexpr std::string_view kTextTokenizer = "standard";
constexpr std::string_view kTextStages =
  "split_text(case := 'lower') | "
  "normalize_tokens('en_US.UTF-8', accent := false)";

catalog::Lookup LookupForCreate(duckdb::ClientContext& context,
                                const catalog::RunScope* scope) {
  const auto lookup = catalog::RunLookup(context, scope);
  auto acting = lookup.ActsAs();
  acting.lookups = &catalog::RoleAccess::System();
  return {context, context.View(), lookup.Scope(), acting};
}

irs::containers::FlatHashSet<irs::field_id> TextColumns(
  const catalog::LocalRelation& table) {
  irs::containers::FlatHashSet<irs::field_id> columns;
  table.version->ForEachIndex(
    table.object->header.oid, [&](const catalog::Object& index) {
      for (const auto& key : index.As<catalog::IndexDefinition>().form->keys) {
        columns.insert(key.column);
      }
    });
  return columns;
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

std::unique_ptr<duckdb::FunctionData> BindIndexChange(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input) {
  if (input.binder) {
    input.binder->GetStatementProperties().Writes(0);
  }
  return BindEsIndexArgs(context, input);
}

std::unique_ptr<duckdb::FunctionData> BindRefresh(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput& input) {
  auto data = std::make_unique<EsIndexBindData>();
  if (!input.inputs[0].IsNull()) {
    data->index = input.inputs[0].GetValue<std::string>();
  }
  if (input.binder) {
    data->scope = input.binder->GetRunScope();
  }
  return data;
}

template<auto Run>
class RunOnce {
 public:
  using Result = std::invoke_result_t<decltype(Run), duckdb::ClientContext&,
                                      const EsIndexBindData&>;

  explicit RunOnce(const EsIndexBindData& data) noexcept : _data{data} {}

  const Result* Next(duckdb::ClientContext& context) {
    if (_result) {
      return nullptr;
    }
    _result.emplace(Run(context, _data));
    return &*_result;
  }
  double Progress() const noexcept { return _result ? 100.0 : 0.0; }

 private:
  const EsIndexBindData& _data;
  std::optional<Result> _result;
};

template<auto Run>
RunOnce<Run> ListOnce(duckdb::ClientContext&,
                      duckdb::TableFunctionInitInput& input) {
  return RunOnce<Run>{irs::utils::downCast<EsIndexBindData>(*input.bind_data)};
}

constexpr std::tuple kAcknowledged{Col{"acknowledged", std::identity{}}};
constexpr std::tuple kMappings{Col{"mappings", std::identity{}}};

void CreateTextIndex(duckdb::ClientContext& context,
                     const catalog::RunScope* scope, std::string_view index,
                     std::span<const std::string_view> text_columns) {
  const auto create = [&](duckdb::CreateStatement&& statement) {
    const auto binder = duckdb::Binder::CreateBinder(context);
    binder->Enter(binder->NewScope(LookupForCreate(context, scope)));
    duckdb::RunStatement(*binder, std::move(statement));
  };
  const auto tokenizer = InEsSchema(kTextTokenizer);
  if (!LookupForCreate(context, scope)
         .Find(catalog::NameSet::Dictionaries, {.name = tokenizer})) {
    auto info = std::make_unique<duckdb::CreateDictionaryInfo>();
    info->name = tokenizer;
    info->stages =
      duckdb::Parser::GetBuiltinParser().ParseSingleExpression(kTextStages);
    for (const auto* feature : {"frequency", "position", "norm"}) {
      info->options.emplace(feature, duckdb::ConstantExpression::Boolean(true));
    }
    create(duckdb::CreateStatement{std::move(info)});
  }

  auto info = std::make_unique<duckdb::CreateIndexInfo>();
  info->name = duckdb::Identifier{absl::StrCat(index, kEsTextIndexSuffix)};
  info->relation = InEsSchema(index);
  info->method = catalog::kInvertedIndexTypeName;
  info->keys.reserve(text_columns.size());
  for (const auto column : text_columns) {
    info->keys.push_back({
      .expression = std::make_shared<const duckdb::ColumnRefExpression>(
        duckdb::Identifier{column}),
      .opclass = tokenizer,
    });
  }
  create(duckdb::CreateStatement{std::move(info)});
}

bool CreateEsIndex(duckdb::ClientContext& context,
                   const EsIndexBindData& data) {
  ValidateIndexName(data.index);
  const auto request = ParseCreateIndexBody(data.index, data.body);
  const auto* scope = data.scope.get();

  const duckdb::QualifiedName schema{duckdb::Identifier{kEsSchema}};
  if (!catalog::RunLookup(context, scope)
         .Find(catalog::NameSet::Schemas,
               {.name = schema, .use = catalog::AclMode::Create})) {
    auto info = std::make_unique<duckdb::CreateSchemaInfo>();
    info->name = schema;
    duckdb::RunStatement(context, scope,
                         duckdb::CreateStatement{std::move(info)});
  } else if (FindEsTable(LookupForCreate(context, scope), data.index,
                         catalog::AclMode::NoRights)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_TABLE),
                    ERR_MSG("index [", data.index, "] already exists"));
  }

  auto info = std::make_unique<duckdb::CreateTableInfo>();
  info->name = InEsSchema(data.index);
  info->columns.reserve(request.mappings.properties.size() + 2);
  const auto add_column = [&](std::string_view name, duckdb::LogicalType type) {
    info->columns.push_back({
      .name = duckdb::Identifier{name},
      .type = std::move(type),
    });
  };
  add_column(kEsIdColumn, duckdb::LogicalType::VARCHAR);
  info->constraints.push_back({
    .type = catalog::Constraint::Type::Primary,
    .columns = {duckdb::Identifier{kEsIdColumn}},
  });
  std::vector<std::string_view> text_columns;
  for (const auto& [field, mapping] : request.mappings.properties) {
    ValidateFieldName(data.index, field);
    add_column(field, EsTypeToLogical(data.index, field, mapping.type));
    if (mapping.type == "text") {
      text_columns.push_back(field);
    }
  }
  add_column(kEsSourceColumn, duckdb::LogicalType::VARCHAR);
  duckdb::RunStatement(context, scope,
                       duckdb::CreateStatement{std::move(info)});

  if (!text_columns.empty()) {
    CreateTextIndex(context, scope, data.index, text_columns);
  }
  return true;
}

bool DropEsIndex(duckdb::ClientContext& context, const EsIndexBindData& data) {
  ValidateIndexName(data.index);
  const auto* scope = data.scope.get();
  // ES "no such index" covers both a missing name and a name that resolves
  // to a non-table relation, so gate the drop on an actual table existing.
  GetEsTable(catalog::RunLookup(context, scope), data.index,
             catalog::AclMode::NoRights);
  duckdb::RunStatement(
    context, scope,
    duckdb::DropStatement{{
      .type = duckdb::ObjectType::Table,
      .objects = {duckdb::ObjectName{InEsSchema(data.index)}},
      .cascade = true,
    }});
  return true;
}

std::string EsMapping(duckdb::ClientContext& context,
                      const EsIndexBindData& data) {
  const auto table = GetEsTable(catalog::RunLookup(context, data.scope.get()),
                                data.index, catalog::AclMode::NoRights);
  const auto text_columns = TextColumns(table);

  sdb::utils::JsonBuilder sb;
  sb.AppendRaw(R"({"properties":{)");
  bool first = true;
  for (const auto& column :
       table.object->As<catalog::TableDefinition>().columns) {
    if (column.name == kEsIdColumn || column.name == kEsSourceColumn) {
      continue;
    }
    const auto es_type =
      LogicalToEsType(column.type, text_columns.contains(column.storage));
    if (es_type.empty()) {
      continue;
    }
    if (!first) {
      sb.Comma();
    }
    first = false;
    sb.AppendQuoted(column.name);
    sb.AppendRaw(R"(:{"type":")");
    sb.AppendRaw(es_type);
    sb.AppendRaw(R"("})");
  }
  sb.AppendRaw("}}");
  return std::string{sb.View()};
}

bool RefreshEsIndex(duckdb::ClientContext& context,
                    const EsIndexBindData& data) {
  const auto lookup = catalog::RunLookup(context, data.scope.get());
  if (const auto& place = context.View().Find(lookup.Scope().place);
      place && place->header.kind == catalog::Kind::Server) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_READ_ONLY_SQL_TRANSACTION),
      ERR_MSG("cannot run es_refresh on database \"", place->header.name,
              "\": it is attached read-only"));
  }
  if (!data.index.empty()) {
    GetEsTable(lookup, data.index, catalog::AclMode::Maintain);
  }
  return true;
}

struct EsIndexRow {
  std::string name;
  uint64_t docs = 0;
};

constexpr std::tuple kIndexColumns{
  Col{"index", &EsIndexRow::name},
  Col{"docs_count", &EsIndexRow::docs},
};

duckdb::ListedRows<EsIndexRow> ListEsIndexes(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
  const auto& data = irs::utils::downCast<EsIndexBindData>(*input.bind_data);
  const auto lookup = catalog::RunLookup(context, data.scope.get());
  const auto place = lookup.Scope().place;
  const auto directory = pg::DirectoryView(context, place);
  const auto& view = directory ? *directory : context.View();
  const auto schema =
    view.VersionOf(place).Find({place, catalog::NameSet::Schemas, kEsSchema});
  catalog::Observer observer{view, catalog::RunRole(context, input.scope)};
  std::vector<EsIndexRow> rows;
  view.ForEachIn(schema, catalog::NameSet::Relations,
                 [&](std::string_view name, const catalog::ObjectPtr& object) {
                   if (object->header.kind == catalog::Kind::Table &&
                       observer.Sees(*object)) {
                     rows.push_back({
                       .name = std::string{name},
                       .docs = object->RunningAs<search::Store>().LiveDocs(),
                     });
                   }
                 });
  return rows;
}

duckdb::FunctionSignature TextArguments(
  std::initializer_list<std::string_view> names) {
  duckdb::FunctionSignature signature;
  for (const auto name : names) {
    signature.AddPositionalOnly(duckdb::Identifier{name},
                                duckdb::LogicalType::VARCHAR);
  }
  return signature;
}

}  // namespace

void RegisterEsIndexFunctions(duckdb::BuiltinFunctions& loader) {
  loader.AddFunction(
    duckdb::ListingFunction<kAcknowledged, ListOnce<CreateEsIndex>,
                            BindIndexChange>("es_create_index",
                                             TextArguments({"index", "body"})));
  loader.AddFunction(
    duckdb::ListingFunction<kAcknowledged, ListOnce<DropEsIndex>,
                            BindIndexChange>("es_drop_index",
                                             TextArguments({"index"})));
  loader.AddFunction(
    duckdb::ListingFunction<kMappings, ListOnce<EsMapping>, BindEsIndexArgs>(
      "es_mapping", TextArguments({"index"})));
  loader.AddFunction(
    duckdb::ListingFunction<kAcknowledged, ListOnce<RefreshEsIndex>,
                            BindRefresh>("es_refresh",
                                         TextArguments({"index"})));
  loader.AddFunction(
    duckdb::ListingFunction<kIndexColumns, ListEsIndexes, BindEsIndexArgs>(
      "es_cat_indices"));
}

}  // namespace sdb::connector
