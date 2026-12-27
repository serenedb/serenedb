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
#include <functional>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/table/listing_function.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/parsed_data/alter_table_info.hpp>
#include <iresearch/parser/parsed_data/create_index_info.hpp>
#include <iresearch/parser/parsed_data/create_schema_info.hpp>
#include <iresearch/parser/parsed_data/create_table_info.hpp>
#include <iresearch/parser/parsed_data/drop_info.hpp>
#include <iresearch/parser/parser.hpp>
#include <iresearch/parser/statement/alter_statement.hpp>
#include <iresearch/parser/statement/create_statement.hpp>
#include <iresearch/parser/statement/drop_statement.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/binder/statement/ddl.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/definition.hpp"
#include "catalog/lookup.hpp"
#include "catalog/relation.hpp"
#include "catalog/rights.hpp"
#include "catalog/statement/change.hpp"
#include "catalog/view.hpp"
#include "connector/functions/es.hpp"
#include "connector/functions/es_alias.hpp"
#include "connector/functions/es_analyzer.hpp"
#include "connector/functions/es_common.hpp"
#include "connector/functions/es_geo.hpp"
#include "connector/functions/es_mapping.hpp"
#include "connector/functions/es_settings.hpp"
#include "connector/functions/es_similarity.hpp"
#include "connector/functions/es_vector.hpp"
#include "connector/index_options.hpp"
#include "pg/catalog/utils/lookup.hpp"
#include "query/config_variable_names.hpp"
#include "search/store.hpp"
#include "server/utils/simdjson_sink.hpp"

namespace sdb::connector {
namespace {

using duckdb::Col;

// What the inverted index gets of a field: the column, or `expression` over it.
// Without a dictionary a value is one term.
struct FieldKey {
  std::string_view column;
  std::string expression;
  std::string dictionary;
  // The other dictionaries that a search needs.
  std::vector<std::string> search_dictionaries;
  // Of an operator class that is no dictionary.
  std::optional<catalog::Options> options;
};

std::string Quoted(std::string_view column) {
  return duckdb::SQLIdentifier::ToString(duckdb::Identifier{column});
}

std::string KeywordSql(std::string_view column, std::string_view limit) {
  return absl::StrCat(kEsKeywordFunction, "(", Quoted(column), ", ",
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
  return absl::StrCat(kEsBooleanFunction, "(", Quoted(column), ")");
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
    subfield || !limit.empty() ? KeywordSql(column, limit) : Quoted(column),
    normalization);
}

// The fields that the inverted indexes over a table have.
class IndexedFields {
 public:
  explicit IndexedFields(const catalog::LocalRelation& table) {
    const auto& version = *table.version;
    version.ForEachIndex(
      table.object->header.oid, [&](const catalog::Object& index) {
        for (const auto& key : index.As<catalog::IndexDefinition>().keys) {
          if (!key.method.empty() && !IsVectorMethod(key.method)) {
            continue;
          }
          auto dictionary = key.dictionary == 0
                              ? std::string{}
                              : version.Find(key.dictionary)->header.name;
          if (key.expression) {
            _expressions.try_emplace(key.expression->ToString(),
                                     std::move(dictionary));
          } else {
            _columns.try_emplace(key.column, std::move(dictionary));
          }
        }
      });
  }

  // The dictionary of the column, empty = whole values, nullopt = the column
  // isn't indexed.
  std::optional<std::string_view> Find(const catalog::Column& column) const {
    const auto it = _columns.find(column.oid);
    return it == _columns.end() ? std::nullopt
                                : std::optional<std::string_view>{it->second};
  }

  std::optional<std::string_view> Find(const std::string& expression) const {
    const auto it = _expressions.find(expression);
    return it == _expressions.end()
             ? std::nullopt
             : std::optional<std::string_view>{it->second};
  }

  bool HasField(const catalog::Column& column, const EsFieldMapping& field,
                const EsAnalyzers& analyzers) const {
    const std::string_view name = column.name;
    const auto expression =
      field.type == "boolean"     ? BooleanSql(name)
      : field.type == "geo_point" ? EsLatitudeSql(Quoted(name))
      : field.type == "keyword" || field.type == "wildcard"
        ? KeywordKeySql(name, field, analyzers, false)
        : std::string{};
    return expression.empty() ? Find(column).has_value()
                              : Find(expression).has_value();
  }

 private:
  irs::containers::FlatHashMap<catalog::Oid, std::string> _columns;
  irs::containers::FlatHashMap<std::string, std::string> _expressions;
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

std::string_view EsTypeOf(const catalog::Column& column,
                          const IndexedFields& indexed) {
  const auto type = EsColumnType(column);
  return type == "keyword" && !indexed.Find(column).value_or("").empty()
           ? "text"
           : type;
}

duckdb::ParsedColumn FieldColumn(std::string_view name,
                                 const EsFieldMapping& field) {
  duckdb::ParsedColumn column{.name = duckdb::Identifier{name},
                              .type = EsTypeToLogical(field)};
  auto& tags = column.tags;
  for (const auto& [parameter, value] : field.parameters) {
    tags[absl::StrCat(kEsParameterTag, parameter)] = value;
  }
  for (const auto& [sub, mapping] : field.fields) {
    tags[absl::StrCat(kEsFieldsTag, sub)] = EsFieldJson(mapping);
  }
  if (IsEsTypeTagged(field.type) ||
      (field.type == "text" && !field.Indexed())) {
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
  auto normalized = field.type == "keyword" || field.type == "wildcard"
                      ? KeywordKeySql(name, field, analyzers, false)
                      : std::string{};
  if (field.type == "text" || field.type == "match_only_text") {
    AddTextKey(name, name, field, {}, analyzers, keys);
  } else if (!normalized.empty()) {
    keyword(std::move(normalized), field);
  } else if (field.type == "geo_point") {
    keyword(EsLatitudeSql(Quoted(name)), field);
    keyword(EsLongitudeSql(Quoted(name)), field);
  } else if (field.type == kEsVectorType) {
    if (field.Indexed()) {
      keys.push_back({.column = name, .options = EsVectorOptions(field)});
    }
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

std::unique_ptr<duckdb::FunctionData> BindIndexChange(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input) {
  if (input.binder) {
    input.binder->GetStatementProperties().Writes(0);
  }
  return BindEsIndexArgs(context, input);
}

struct EsRefreshBindData final : duckdb::TableFunctionData {
  std::string index;
  EsIndicesOptions options;
  std::shared_ptr<const catalog::RunScope> scope;
};

std::unique_ptr<duckdb::FunctionData> BindRefresh(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput& input) {
  auto data = std::make_unique<EsRefreshBindData>();
  if (!input.inputs[0].IsNull()) {
    data->index = input.inputs[0].GetValue<std::string>();
  }
  data->options = EsIndicesOptions::Read(std::span{input.inputs}.subspan(1));
  if (input.binder) {
    data->scope = input.binder->GetRunScope();
  }
  return data;
}

template<typename Data, auto Run>
class RunOnce {
 public:
  using Result =
    std::invoke_result_t<decltype(Run), duckdb::ClientContext&, const Data&>;

  explicit RunOnce(const Data& data) noexcept : _data{data} {}

  const Result* Next(duckdb::ClientContext& context) {
    if (_result) {
      return nullptr;
    }
    _result.emplace(Run(context, _data));
    return &*_result;
  }
  double Progress() const noexcept { return _result ? 100.0 : 0.0; }

 private:
  const Data& _data;
  std::optional<Result> _result;
};

template<auto Run, typename Data = EsIndexBindData>
RunOnce<Data, Run> ListOnce(duckdb::ClientContext&,
                            duckdb::TableFunctionInitInput& input) {
  return RunOnce<Data, Run>{irs::utils::downCast<Data>(*input.bind_data)};
}

constexpr std::tuple kAcknowledged{Col{"acknowledged", std::identity{}}};
constexpr std::tuple kMappings{Col{"mappings", std::identity{}}};

void ExtendIndex(duckdb::ClientContext& context, const catalog::RunScope* scope,
                 catalog::Oid index,
                 std::span<const duckdb::ParsedIndexKey> keys,
                 std::span<const catalog::Oid> dictionaries) {
  const auto binder = duckdb::Binder::CreateBinder(context);
  binder->Enter(
    binder->NewScope(WithoutRights(catalog::RunLookup(context, scope))));
  duckdb::AddIndexKeys(*binder, index, keys, dictionaries);
}

void IndexFields(duckdb::ClientContext& context, const catalog::RunScope* scope,
                 std::string_view index, std::span<const FieldKey> keys) {
  auto info = std::make_unique<duckdb::CreateIndexInfo>();
  info->name = duckdb::Identifier{absl::StrCat(index, kEsTextIndexSuffix)};
  info->relation = InEsSchema(index);
  info->method = catalog::kInvertedIndexTypeName;
  info->keys.reserve(keys.size());
  std::vector<std::string_view> searched;
  for (const auto& [name, sql, dictionary, search_dictionaries, options] :
       keys) {
    auto& key = info->keys.emplace_back();
    if (sql.empty()) {
      key.expression = std::make_shared<const duckdb::ColumnRefExpression>(
        duckdb::Identifier{name});
    } else {
      key.expression =
        duckdb::Parser::GetBuiltinParser().ParseSingleExpression(sql);
    }
    if (!dictionary.empty()) {
      CreateEsDictionary(context, scope, dictionary);
      key.opclass = InEsSchema(dictionary);
    }
    if (options) {
      key.opclass =
        duckdb::QualifiedName{duckdb::Identifier{catalog::kHnswKeyMethod}};
      key.options = *options;
    }
    for (const auto& used : search_dictionaries) {
      CreateEsDictionary(context, scope, used);
      searched.push_back(used);
    }
  }
  const auto lookup = WithoutRights(catalog::RunLookup(context, scope));
  std::vector<catalog::Oid> dictionaries;
  dictionaries.reserve(searched.size());
  for (const auto used : searched) {
    const auto name = InEsSchema(used);
    dictionaries.push_back(
      lookup.Get(catalog::NameSet::Dictionaries, {.name = name}).header.oid);
  }
  const auto find = [&](const catalog::Lookup& names) {
    const auto table = GetEsTable(names, index, catalog::AclMode::NoRights);
    catalog::Oid found = 0;
    table.version->ForEachIndex(table.object->header.oid,
                                [&](const catalog::Object& existing) {
                                  if (existing.header.name == info->name.name) {
                                    found = existing.header.oid;
                                  }
                                });
    return found;
  };
  if (const auto existing = find(lookup)) {
    ExtendIndex(context, scope, existing, info->keys, dictionaries);
    return;
  }
  RunEsStatement(context, scope, duckdb::CreateStatement{info->Copy()});
  if (!dictionaries.empty()) {
    ExtendIndex(context, scope,
                find(WithoutRights(catalog::RunLookup(context, scope))), {},
                dictionaries);
  }
}

bool CreateIndex(duckdb::ClientContext& context, const EsIndexBindData& data) {
  const auto* scope = data.scope.get();
  const auto mapping = ParseCreateIndexBody(data.index, data.body);
  auto aliases = ReadEsIndexAliases(data.index, data.body);
  CreateEsIndex(context, scope, data.index, mapping);
  if (!aliases.empty()) {
    ApplyEsAliasActions(context, scope, aliases);
  }
  return true;
}

bool DropIndex(duckdb::ClientContext& context, const EsIndexBindData& data) {
  ValidateIndexName(data.index);
  const auto* scope = data.scope.get();
  const auto lookup = catalog::RunLookup(context, scope);
  if (FindEsAlias(lookup, data.index)) {
    ThrowMatchesAlias(data.index);
  }
  // ES "no such index" covers both a missing name and a name that resolves
  // to a non-table relation, so gate the drop on an actual table existing.
  GetEsTable(lookup, data.index, catalog::AclMode::NoRights);
  duckdb::RunStatement(
    context, scope,
    duckdb::DropStatement{{
      .type = duckdb::ObjectType::Table,
      .objects = {duckdb::ObjectName{InEsSchema(data.index)}},
      .cascade = true,
    }});
  return true;
}

template<bool Internal>
std::string ShowMapping(duckdb::ClientContext& context,
                        const EsIndexBindData& data) {
  return EsMappings(GetEsTable(catalog::RunLookup(context, data.scope.get()),
                               data.index, catalog::AclMode::NoRights),
                    Internal);
}

bool RefreshIndex(duckdb::ClientContext& context,
                  const EsRefreshBindData& data) {
  const auto lookup = catalog::RunLookup(context, data.scope.get());
  if (const auto& place = context.View().Find(lookup.Scope().place);
      place && place->header.kind == catalog::Kind::Server) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_READ_ONLY_SQL_TRANSACTION),
      ERR_MSG("cannot run es_refresh on database \"", place->header.name,
              "\": it is attached read-only"));
  }
  if (!data.index.empty() &&
      !FindEsTable(lookup, data.index, catalog::AclMode::Maintain)) {
    for (const auto& index :
         ResolveEsIndices(lookup, data.index, data.options)) {
      catalog::Check(lookup.View(), *lookup.ActsAs().privileges,
                     *index.table.object, catalog::AclMode::Maintain)
        .Require();
    }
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

duckdb::ListedRows<EsIndexRow> ListIndexes(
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
  absl::c_sort(rows, [](const EsIndexRow& lhs, const EsIndexRow& rhs) {
    return lhs.name < rhs.name;
  });
  return rows;
}

// The parameters that a field keeps from its creation.
constexpr auto kEsFixedParameters = std::to_array<std::string_view>({
  "analyzer",
  "dims",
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
  "scaling_factor",
  "similarity",
  "store",
  "term_vector",
  "time_series_metric",
  "value",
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
  if (field.type == "text" || field.type == "match_only_text") {
    const auto dictionaries = analyzers.DictionariesOf(name, field);
    append("dictionary", dictionary);
    append("search_dictionary", dictionaries.search);
    append("quote_dictionary", dictionaries.quote);
  }
  append("normalization", analyzers.NormalizationOf(name, field));
}

}  // namespace

std::string EsMappings(const catalog::LocalRelation& relation, bool internal) {
  const auto& table = relation.object->As<catalog::TableDefinition>();
  const IndexedFields indexed{relation};
  const EsAnalyzers analyzers{table.tags};
  const EsSimilarities similarities{table.tags};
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
  for (const auto& [name, path] : EsFieldAliases(table)) {
    start_field(name);
    sb.AppendRaw(R"(:{"type":"alias")");
    AppendEsParameter(sb, "path", path);
    sb.EndObject();
  }
  for (const auto& column : table.columns) {
    const auto& name = column.name;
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
    for (const auto& [tag, value] : column.tags) {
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

void SetFieldAliases(const EsTypeMapping& mapping, catalog::Tags& tags,
                     absl::FunctionRef<bool(std::string_view)> exists) {
  const auto is_new = [&](std::string_view path) {
    const auto top = EsTopName(path);
    const auto it = mapping.properties.find(top);
    return it != mapping.properties.end() &&
           it->second.type != kEsDisabledType &&
           it->second.type != kEsAliasType &&
           (top == path ||
            it->second.fields.contains(path.substr(top.size() + 1)));
  };
  for (const auto& [name, field] : mapping.properties) {
    if (field.type != kEsAliasType) {
      continue;
    }
    const auto path = field.Get("path");
    if (!is_new(path) && !exists(path)) {
      RefuseEsMapping(absl::StrCat(
        "Invalid [path] value [", path, "] for field alias [", name,
        "]: an alias must refer to an existing field in the mappings, which is "
        "neither an alias nor an object."));
    }
    auto value = absl::StrCat(name, ".", path);
    const auto known = absl::c_find_if(tags, [&](const auto& tag) {
      return absl::StartsWith(tag.first, kEsFieldAliasTag) &&
             EsTopName(tag.second) == name;
    });
    if (known == tags.end()) {
      tags[absl::StrCat(kEsFieldAliasTag, tags.size())] = std::move(value);
    } else {
      tags[known->first] = std::move(value);
    }
  }
}

bool IgnoresMalformed(const EsTypeMapping& mapping) {
  return absl::c_any_of(mapping.properties, [](const auto& entry) {
    return entry.second.Get("ignore_malformed") == "true";
  });
}

duckdb::ParsedColumn IgnoredColumn() {
  return {.name = duckdb::Identifier{kEsIgnoredColumn},
          .type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR)};
}

catalog::LocalRelation GetOwned(duckdb::ClientContext& context,
                                const catalog::RunScope* scope,
                                std::string_view index, std::string_view what) {
  const auto lookup = catalog::RunLookup(context, scope);
  auto table = GetEsTable(lookup, index, catalog::AclMode::NoRights);
  if (table.directory) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_READ_ONLY_SQL_TRANSACTION),
      ERR_MSG("cannot run ", what, ": the database is attached read-only"));
  }
  catalog::Check(lookup.View(), *lookup.ActsAs().privileges, *table.object,
                 catalog::AclMode::Own)
    .Require();
  return table;
}

void ReplaceDefinition(duckdb::ClientContext& context,
                       const catalog::RunScope* scope, catalog::Oid table,
                       std::shared_ptr<const catalog::TableDefinition> after) {
  catalog::Change change{context, scope};
  change.Put(change.Get(table), std::move(after));
  std::move(change).Apply();
}

// `columns` and `tags` are those of the index once it has the mapping.
void CheckCopyTargets(std::string_view index, const EsTypeMapping& mapping,
                      const auto& columns, const catalog::Tags& tags) {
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
      const auto column = absl::c_find_if(columns, [&](const auto& column) {
        return std::string_view{column.name} == path.first;
      });
      if (!path.second.empty() && column != columns.end() &&
          column->tags.contains(absl::StrCat(kEsFieldsTag, path.second))) {
        refuse("[copy_to] may not be used to copy to a multi-field: [", target,
               "]");
      }
      ValidateEsFieldName(index, target);
    }
  }
}

}  // namespace

void CreateEsIndex(duckdb::ClientContext& context,
                   const catalog::RunScope* scope, std::string_view index,
                   const EsTypeMapping& mapping) {
  ValidateIndexName(index);
  const duckdb::QualifiedName schema{duckdb::Identifier{kEsSchema}};
  const auto lookup = catalog::RunLookup(context, scope);
  if (!lookup.Find(catalog::NameSet::Schemas,
                   {.name = schema, .use = catalog::AclMode::Create})) {
    auto info = std::make_unique<duckdb::CreateSchemaInfo>();
    info->name = schema;
    duckdb::RunStatement(context, scope,
                         duckdb::CreateStatement{std::move(info)});
  } else if (const auto all = WithoutRights(lookup); FindEsAlias(all, index)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_NAME),
      ERR_MSG("Invalid index name [", index, "], already exists as alias"));
  } else if (FindEsTable(all, index, catalog::AclMode::NoRights)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_TABLE),
                    ERR_MSG("index [", index, "] already exists"));
  }
  auto options = std::make_unique<duckdb::CreateTableInfo>();
  options->name = InEsSchema(index);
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
    options->columns.push_back(
      {.name = duckdb::Identifier{name}, .type = std::move(type)});
  };

  add_column(kEsIdColumn, duckdb::LogicalType::VARCHAR);
  options->constraints.push_back({
    .type = catalog::Constraint::Type::Primary,
    .columns = {duckdb::Identifier{kEsIdColumn}},
  });
  for (const auto& [name, field] : mapping.properties) {
    ValidateEsFieldName(index, name);
    if (field.type == kEsDisabledType) {
      options->tags[absl::StrCat(kEsDisabledTag, options->tags.size())] = name;
      continue;
    }
    if (field.type == kEsAliasType) {
      continue;
    }
    options->columns.push_back(FieldColumn(name, field));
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
  SetFieldAliases(mapping, options->tags,
                  [](std::string_view) { return false; });
  // Elasticsearch's default needs nothing stored to skip documents by.
  if (text_scorers.size() == 1 && !text_scorers.begin()->empty()) {
    options->options[std::string{kOptimizeTopKSetting}] =
      duckdb::ConstantExpression::String(std::string{*text_scorers.begin()});
  }
  add_column(kEsSourceColumn, duckdb::LogicalType::VARCHAR);
  if (options->tags.contains(std::string{kEsIgnoreMalformedTag}) ||
      IgnoresMalformed(mapping)) {
    options->columns.push_back(IgnoredColumn());
  }
  CheckCopyTargets(index, mapping, options->columns, options->tags);

  RunEsStatement(context, scope, duckdb::CreateStatement{std::move(options)});
  if (!keys.empty()) {
    IndexFields(context, scope, index, keys);
  }
}

void AddEsFields(duckdb::ClientContext& context, const catalog::RunScope* scope,
                 std::string_view index, const EsTypeMapping& mapping) {
  const auto found = GetOwned(context, scope, index, "a mapping change");
  const auto& table = found.object->As<catalog::TableDefinition>();
  const auto oid = found.object->header.oid;
  const auto find = [](auto& columns, std::string_view name) {
    const auto it = absl::c_find_if(
      columns, [&](const auto& column) { return column.name == name; });
    return it == columns.end() ? nullptr : &*it;
  };

  const IndexedFields indexed{found};
  const auto disabled = EsDisabledFields(table);
  const auto aliases = EsFieldAliases(table);
  bool realias = false;
  const EsAnalyzers analyzers{table.tags};
  const EsSimilarities similarities{table.tags};
  std::shared_ptr<catalog::TableDefinition> changed;
  const auto definition = [&]() -> catalog::TableDefinition& {
    if (!changed) {
      changed = std::make_shared<catalog::TableDefinition>(table);
    }
    return *changed;
  };
  std::set<std::string> dictionaries;
  std::vector<duckdb::ParsedColumn> added;
  std::vector<FieldKey> keys;
  for (const auto& [name, field] : mapping.properties) {
    ValidateEsFieldName(index, name);
    const auto* mapped = find(table.columns, name);
    const bool was_disabled = disabled.contains(name);
    const bool disable = field.type == kEsDisabledType;
    if (field.type == kEsAliasType ? mapped || was_disabled
                                   : aliases.contains(name)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Cannot merge a field alias mapping [", name,
                "] with a mapping that is not for a field alias."));
    }
    if (field.type == kEsAliasType) {
      const auto known = aliases.find(name);
      realias |= known == aliases.end() || known->second != field.Get("path");
      continue;
    }
    if (disable ? mapped != nullptr : was_disabled) {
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
    const auto& column = *mapped;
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
      if (parameter == "value" && existing.Get(parameter).empty()) {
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
      const auto used = analyzers.DictionariesOf(path, given);
      for (const auto& dictionary : {used.search, used.quote}) {
        if (!dictionary.empty()) {
          dictionaries.insert(dictionary);
        }
      }
    };
    if (type == "text") {
      create(name, field);
    }
    CheckScorers(name, field, similarities);
    auto existing = EsColumnMapping(column, type);
    if (existing.Indexed() && existing.Get("ignore_above").empty() &&
        !indexed.HasField(column, existing, analyzers)) {
      existing.parameters["index"] = "false";
    }
    for (const auto parameter : kEsFixedParameters) {
      if (parameter != "doc_values" || type != "text") {
        keep(name, parameter, existing, field);
      }
    }
    const auto set = [&](std::string tag, std::string value) {
      const auto& tags = column.tags;
      const auto it = tags.find(tag);
      if (it == tags.end() ? !value.empty() : it->second != value) {
        auto& changed_tags = find(definition().columns, name)->tags;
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
          "search_analyzer", "search_quote_analyzer", "synthetic_source_keep",
          "value"}) {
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
  if (realias) {
    SetFieldAliases(mapping, definition().tags, [&](std::string_view path) {
      const auto top = EsTopName(path);
      const auto* column = find(table.columns, top);
      return column &&
             (top == path ||
              !EsTag(*column,
                     absl::StrCat(kEsFieldsTag, path.substr(top.size() + 1)))
                 .empty());
    });
  }
  if (mapping.dynamic) {
    const auto tag = table.tags.find(kEsDynamicTag);
    if (tag == table.tags.end() || tag->second != *mapping.dynamic) {
      definition().tags[std::string{kEsDynamicTag}] = *mapping.dynamic;
    }
  }
  CheckEsTemplates(mapping, analyzers, similarities);
  for (const auto& [name, value] : mapping.tags) {
    const auto tag = table.tags.find(name);
    if (tag == table.tags.end() || tag->second != value) {
      definition().tags[std::string{name}] = value;
    }
  }
  if (IgnoresMalformed(mapping) && !find(table.columns, kEsIgnoredColumn)) {
    added.push_back(IgnoredColumn());
  }
  if (changed) {
    ReplaceDefinition(context, scope, oid, std::move(changed));
  }
  for (const auto& dictionary : dictionaries) {
    CreateEsDictionary(context, scope, dictionary);
  }
  if (!added.empty()) {
    auto info = std::make_unique<duckdb::AlterTableInfo>();
    info->target.object = duckdb::ObjectName{InEsSchema(index)};
    for (auto& column : added) {
      info->actions.emplace_back(
        duckdb::AlterTableInfo::AddColumn{.column = std::move(column)});
    }
    duckdb::RunStatement(context, scope,
                         duckdb::AlterStatement{std::move(info)});
  }
  const auto& after = context.View().Get(oid).As<catalog::TableDefinition>();
  CheckCopyTargets(index, mapping, after.columns, after.tags);
  if (!keys.empty()) {
    IndexFields(context, scope, index, keys);
  }
}

void SetEsSettings(duckdb::ClientContext& context,
                   const catalog::RunScope* scope, std::string_view index,
                   std::string_view body, bool preserve) {
  const auto found = GetOwned(context, scope, index, "a settings change");
  auto changed = std::make_shared<catalog::TableDefinition>(
    found.object->As<catalog::TableDefinition>());
  UpdateEsSettings(index, body, preserve, changed->tags);
  ReplaceDefinition(context, scope, found.object->header.oid,
                    std::move(changed));
}

void RegisterEsIndexFunctions(duckdb::BuiltinFunctions& loader) {
  const auto kVarchar = duckdb::LogicalType::VARCHAR;
  const auto kBoolean = duckdb::LogicalType::BOOLEAN;
  using Arguments = std::vector<duckdb::LogicalType>;
  loader.AddFunction(
    duckdb::ListingFunction<kAcknowledged, ListOnce<CreateIndex>,
                            BindIndexChange>(
      "es_create_index", EsArguments({{kVarchar, kVarchar}})));
  loader.AddFunction(duckdb::ListingFunction<kAcknowledged, ListOnce<DropIndex>,
                                             BindIndexChange>(
    "es_drop_index", EsArguments({{kVarchar}})));
  loader.AddFunction(
    duckdb::ListingFunction<kMappings, ListOnce<ShowMapping<false>>,
                            BindEsIndexArgs>("es_mapping",
                                             EsArguments({{kVarchar}})));
  // What a search needs to know of the mapping, for the HTTP handlers.
  loader.AddFunction(
    duckdb::ListingFunction<kMappings, ListOnce<ShowMapping<true>>,
                            BindEsIndexArgs>("sdb_es_field_types",
                                             EsArguments({{kVarchar}})));
  loader.AddFunction(
    duckdb::ListingFunction<kIndexColumns, ListIndexes, BindEsIndexArgs>(
      "es_cat_indices"));
  for (auto arguments : {Arguments{kVarchar},
                         Arguments{kVarchar, kBoolean, kBoolean, kBoolean}}) {
    loader.AddFunction(
      duckdb::ListingFunction<
        kAcknowledged, ListOnce<RefreshIndex, EsRefreshBindData>, BindRefresh>(
        "es_refresh", EsArguments(arguments)));
  }
}

}  // namespace sdb::connector
