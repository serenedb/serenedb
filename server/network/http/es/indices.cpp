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

#include "network/http/es/indices.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

#include <algorithm>
#include <bit>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/storage/object_cache.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <optional>
#include <utility>

#include "catalog/definition.hpp"
#include "catalog/es_alias.hpp"
#include "catalog/version.hpp"
#include "connector/functions/es.hpp"
#include "connector/functions/es_common.hpp"
#include "connector/functions/es_mapping.hpp"
#include "connector/functions/es_vector.hpp"
#include "connector/functions/es_write.hpp"
#include "network/http/common.hpp"
#include "network/http/es/common.hpp"
#include "network/http/es/parameters.hpp"
#include "network/http/prepared_source.hpp"
#include "network/http/result_texts.hpp"

namespace sdb::network::http::es {
namespace {

// A definition never changes: a change is another object, also one that isn't
// committed or gets rolled back.
class CachedFieldTypes final : public duckdb::ObjectCacheEntry {
 public:
  explicit CachedFieldTypes(const catalog::LocalRelation& table) {
    _definitions.push_back(table.object->definition);
    const auto& version = *table.version;
    version.ForEachIndex(
      table.object->header.oid, [&](const catalog::Object& index) {
        _definitions.push_back(index.definition);
        for (const auto& key : index.As<catalog::IndexDefinition>().keys) {
          if (key.dictionary != 0) {
            _dictionaries.try_emplace(
              key.dictionary, version.Find(key.dictionary)->header.name);
          }
        }
      });
    SDB_ENSURE(ParseFieldTypes(connector::EsMappings(table, true), _fields),
               "malformed index mapping");
    _memory = sizeof(*this) + _fields.size() * kFieldMemory;
  }

  bool IsCurrent(const catalog::LocalRelation& table) const {
    size_t same = _definitions.front() == table.object->definition;
    size_t count = 1;
    const auto& version = *table.version;
    version.ForEachIndex(
      table.object->header.oid, [&](const catalog::Object& index) {
        same += absl::c_linear_search(_definitions, index.definition);
        ++count;
      });
    return same == count && count == _definitions.size() &&
           absl::c_all_of(_dictionaries, [&](const auto& dictionary) {
             const auto& object = version.Find(dictionary.first);
             return object && object->header.name == dictionary.second;
           });
  }

  const FieldTypes& Fields() const { return _fields; }

  duckdb::idx_t GetEstimatedCacheMemory() const final { return _memory; }

 private:
  // With its names and the entry of the map.
  static constexpr size_t kFieldMemory = 2 * sizeof(FieldTypes::value_type);

  // Of the table and its indexes.
  std::vector<std::shared_ptr<const catalog::Definition>> _definitions;
  irs::containers::FlatHashMap<catalog::Oid, std::string> _dictionaries;
  FieldTypes _fields;
  size_t _memory = 0;
};

std::string_view TypeIn(const SearchTarget& target, std::string_view field) {
  if (field == "_id") {
    return "keyword";
  }
  if (field == "_doc" || field == "_shard_doc") {
    return "long";
  }
  if (field == "_score") {
    return "float";
  }
  const auto it = target.fields->find(field);
  return it == target.fields->end() ? std::string_view{} : it->second.type;
}

bool IsWhole(std::string_view type) {
  return type == "long" || type == "integer" || type == "short" ||
         type == "byte";
}

bool IsFloat(std::string_view type) {
  return type == "float" || type == "half_float";
}

bool IsFloating(std::string_view type) {
  return type == "double" || type == "scaled_float" || IsFloat(type);
}

bool IsText(std::string_view type) {
  return type == "keyword" || type == "wildcard" || type == "constant_keyword";
}

bool IsNumeric(std::string_view type) {
  return IsWhole(type) || IsFloating(type);
}

// The SQL type that holds the field's values of both indices as Elasticsearch
// compares them; empty = the types don't go together.
std::string_view CommonType(std::string_view lhs, std::string_view rhs) {
  if (IsWhole(lhs) && IsWhole(rhs)) {
    return "BIGINT";
  }
  if (IsFloat(lhs) && IsFloat(rhs)) {
    return "FLOAT";
  }
  if (IsNumeric(lhs) && IsNumeric(rhs)) {
    return "DOUBLE";
  }
  if (IsText(lhs) && IsText(rhs)) {
    return "VARCHAR";
  }
  return {};
}

struct FieldColumn {
  std::string_view cast;  // empty = as it is stored
  std::string_view type;  // of one of the indices, empty = unmapped
  bool compatible = true;
  bool everywhere = true;
};

template<typename TypeOf>
FieldColumn JoinColumns(const std::vector<SearchTarget>& targets,
                        TypeOf type_of) {
  FieldColumn column;
  for (const auto& target : targets) {
    const auto type = type_of(target);
    if (type.empty()) {
      column.everywhere = false;
    } else if (column.type.empty()) {
      column.type = type;
    } else if (type != column.type) {
      const auto common = CommonType(column.type, type);
      column.compatible &= !common.empty();
      if (column.cast != "DOUBLE") {
        column.cast = common;
      }
      if (IsFloating(type)) {
        column.type = type;
      }
    }
  }
  return column;
}

FieldColumn FindColumn(const std::vector<SearchTarget>& targets,
                       std::string_view field) {
  return JoinColumns(
    targets, [&](const SearchTarget& target) { return TypeIn(target, field); });
}

FieldColumn SortedColumn(const std::vector<SearchTarget>& targets, size_t i) {
  return JoinColumns(targets, [&](const SearchTarget& target) {
    const auto& field = target.spec.sort_fields[i];
    const auto type = TypeIn(target, field.name);
    return type.empty() ? std::string_view{field.unmapped_type} : type;
  });
}

std::string Cast(std::string_view sql, std::string_view type) {
  return type.empty() ? std::string{sql}
                      : absl::StrCat("CAST(", sql, " AS ", type, ")");
}

std::string SortAlias(size_t i) { return absl::StrCat("\"_sort", i, "\""); }

std::string SortColumns(const std::vector<SearchTarget>& targets,
                        const SearchTarget& target) {
  std::string sql;
  for (size_t i = 0; i < target.spec.sort_fields.size(); ++i) {
    const auto& field = target.spec.sort_fields[i];
    if (targets.size() == 1) {
      absl::StrAppend(&sql, ", ", field.shown);
      continue;
    }
    // Where the types differ, so do the values that stand for a missing one.
    const auto cast = SortedColumn(targets, i).cast;
    absl::StrAppend(
      &sql, ", ",
      cast.empty() || cast == "VARCHAR"
        ? field.shown
        : absl::StrCat("coalesce(", Cast(field.shown, cast), ", ",
                       Cast(SqlLiteral(absl::StripPrefix(
                              absl::StripSuffix(field.missing, "\""), "\"")),
                            cast),
                       ")"),
      " AS ", SortAlias(i));
  }
  return sql;
}

std::string OrderBy(const SearchRequest& spec, bool several) {
  std::string sql;
  if (spec.any_order) {
    return sql;
  }
  for (size_t i = 0; i < spec.sort_fields.size(); ++i) {
    const auto& field = spec.sort_fields[i];
    const auto column = several ? SortAlias(i) : field.column;
    absl::StrAppend(&sql, i == 0 ? " ORDER BY " : ", ",
                    field.by_millisecond
                      ? absl::StrCat("date_trunc('milliseconds', ", column, ")")
                      : column,
                    field.descending ? " DESC" : " ASC",
                    field.nulls_first ? " NULLS FIRST" : " NULLS LAST");
  }
  return sql;
}

FieldColumn CollapsedColumn(const std::vector<SearchTarget>& targets) {
  const auto& field = targets.front().spec.collapse->field;
  return JoinColumns(targets, [&](const SearchTarget& target) {
    return target.spec.collapse->column.empty() ? std::string_view{}
                                                : TypeIn(target, field);
  });
}

bool RefusesCollapse(const std::vector<SearchTarget>& targets,
                     HttpResponseWriter& writer) {
  const auto column = CollapsedColumn(targets);
  if (column.everywhere && column.compatible) {
    return false;
  }
  const auto& field = targets.front().spec.collapse->field;
  WriteError(
    writer, HttpStatus::BadRequest, "illegal_argument_exception",
    column.everywhere
      ? absl::StrCat("Can't collapse on field [", field,
                     "]; the field has incompatible types across the indices")
      : absl::StrCat("no mapping found for `", field,
                     "` in order to collapse on"));
  return true;
}

bool AnyVaries(const std::vector<SearchTarget>& targets) {
  return absl::c_any_of(
    targets, [](const SearchTarget& target) { return target.spec.Varies(); });
}

// The indices' hits can differ in the constant part of the score alone.
bool ConstantsDiffer(const std::vector<SearchTarget>& targets) {
  const auto matching = Matching(targets);
  return absl::c_any_of(matching, [&](const SearchTarget* target) {
    return target->spec.score != matching.front()->spec.score;
  });
}

// Of a statement that asks for no scores but those of a min_score.
Condition::Use UseOf(const SearchRequest& spec) {
  return spec.has_min_score                ? Condition::Use::Score
         : spec.uses_match || spec.Ranks() ? Condition::Use::Filter
                                           : Condition::Use::Scan;
}

std::string From(const SearchTarget& target) {
  return From(target, UseOf(target.spec), {&target.spec.where});
}

// A date_nanos is cut to milliseconds by its column.
std::string_view AggregatedType(std::string_view type) {
  return type == "date_nanos" ? "date" : type;
}

// The documents of a missing or filter aggregation.
Condition CountedBy(const SearchTarget& target, const Aggregation& agg) {
  return Condition::All(
    {target.spec.where,
     agg.kind == Aggregation::Kind::kMissing
       ? Condition{absl::StrCat(agg.column, " IS NULL")}
       : FilterCondition(target, agg.filters.front().filter)});
}

// Which of the filters each document matches.
std::string FilterFlags(const SearchTarget& target, const Aggregation& agg) {
  std::string sql;
  for (size_t i = 0; i < agg.filters.size(); ++i) {
    absl::StrAppend(&sql, i == 0 ? "" : ", ", "coalesce(",
                    FilterCondition(target, agg.filters[i].filter)
                      .Sql(Condition::Use::Filter),
                    ", FALSE) AS \"_f", i, "\"");
  }
  return sql;
}

bool RefusesAggregation(const std::vector<SearchTarget>& targets,
                        const Aggregation& agg, HttpResponseWriter& writer) {
  const auto column = FindColumn(targets, agg.field);
  const bool agrees = [&] {
    switch (agg.kind) {
      case Aggregation::Kind::kValueCount:
      case Aggregation::Kind::kMissing:
        return true;
      case Aggregation::Kind::kCardinality:
        return column.compatible &&
               absl::c_none_of(targets, [&](const SearchTarget& target) {
                 const auto type = TypeIn(target, agg.field);
                 return !type.empty() && IsWhole(type) != IsWhole(column.type);
               });
      default:
        return column.compatible;
    }
  }();
  if (!agrees) {
    WriteError(
      writer, HttpStatus::BadRequest, "illegal_argument_exception",
      absl::StrCat("Merging/Reducing the aggregations failed when computing ",
                   "the aggregation [", agg.name, "] because the field you ",
                   "gave in the aggregation query existed as two different ",
                   "types in two different indices"));
  }
  return !agrees;
}

// Planning would fail as well, only later.
void RefuseAlias(duckdb::ClientContext& context, std::string_view index) {
  context.RunFunctionInTransaction([&] {
    const auto name = connector::InEsSchema(index);
    const auto found = catalog::SessionLookup(context).FindRelation(
      {.name = name, .use = catalog::AclMode::NoRights});
    const auto* relation =
      found ? std::get_if<catalog::LocalRelation>(&*found) : nullptr;
    if (relation && catalog::ReadEsAlias(*relation->object)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_TABLE),
                      ERR_MSG("no such index [", index, "]"));
    }
  });
}

}  // namespace

std::shared_ptr<const FieldTypes> FieldTypesOf(
  const catalog::LocalRelation& table) {
  auto& cache = duckdb::GlobalObjectCache::Get();
  const auto& objects = irs::Runtime::Get().Objects();
  auto key = absl::StrCat(table.object->header.oid);
  auto entry = cache.Get<CachedFieldTypes>(objects, key);
  if (!entry || !entry->IsCurrent(table)) {
    entry = std::make_shared<CachedFieldTypes>(table);
    cache.Put(objects, std::move(key), entry);
  }
  const auto& fields = entry->Fields();
  return {std::move(entry), &fields};
}

QueryTask RunSql(RequestContext& ctx, std::string_view sql,
                 HttpResponseWriter& writer, std::string_view index) {
  auto result = co_await ctx.RunQuery(sql, false);
  if (result->HasError()) {
    WriteSqlError(writer, result->GetErrorObject(), index);
    co_return nullptr;
  }
  co_return std::move(result);
}

std::string ReadWildcards(std::string_view states,
                          connector::EsIndicesOptions& out) {
  if (states.empty()) {
    return {};
  }
  out.expand_wildcards = false;
  for (const std::string_view state : absl::StrSplit(states, ',')) {
    if (state == "open" || state == "all") {
      out.expand_wildcards = true;
    } else if (state == "none") {
      out.expand_wildcards = false;
    } else if (state != "closed" && state != "hidden") {
      return absl::StrCat("No valid expand wildcard value [", state, "]");
    }
  }
  return {};
}

bool ReadIndicesOptions(const HttpRequest& request,
                        connector::EsIndicesOptions& out,
                        HttpResponseWriter& writer) {
  out.ignore_unavailable = QueryFlag(request, "ignore_unavailable", false);
  out.allow_no_indices = QueryFlag(request, "allow_no_indices", true);
  if (const auto error = ReadWildcards(request.Query("expand_wildcards"), out);
      !error.empty()) {
    WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
               error);
    return false;
  }
  return true;
}

std::string OptionArguments(const connector::EsIndicesOptions& options) {
  const connector::EsIndicesOptions defaults;
  if (options.ignore_unavailable == defaults.ignore_unavailable &&
      options.allow_no_indices == defaults.allow_no_indices &&
      options.expand_wildcards == defaults.expand_wildcards) {
    return {};
  }
  std::string sql;
  for (const bool flag : {options.ignore_unavailable, options.allow_no_indices,
                          options.expand_wildcards}) {
    absl::StrAppend(&sql, flag ? ", true" : ", false");
  }
  return sql;
}

yaclib::Task<bool> FetchIndices(RequestContext& ctx,
                                std::string_view expression,
                                const connector::EsIndicesOptions& options,
                                bool searches, std::vector<FoundIndex>& out,
                                HttpResponseWriter& writer) {
  const auto result = co_await RunSql(
    ctx,
    absl::StrCat(
      searches ? "CALL sdb_es_searched_indices(" : "CALL sdb_es_indices(",
      SqlLiteral(expression), OptionArguments(options), ")"),
    writer);
  if (!result) {
    co_return false;
  }
  const ColumnTexts names{*result, 0, CellText::kSqlText};
  const ColumnTexts mappings{*result, 1, CellText::kSqlText};
  const ColumnTexts filters{*result, 2, CellText::kSqlText};
  out.reserve(names.size());
  for (size_t row = 0; row < names.size(); ++row) {
    out.emplace_back(
      std::string{names[row]}, std::string{mappings[row]},
      filters.IsNull(row) ? std::string{} : std::string{filters[row]});
  }
  co_return true;
}

yaclib::Task<bool> FetchIndices(RequestContext& ctx, const HttpRequest& request,
                                std::vector<FoundIndex>& out,
                                HttpResponseWriter& writer) {
  connector::EsIndicesOptions options;
  if (!ReadIndicesOptions(request, options, writer)) {
    co_return false;
  }
  co_return co_await FetchIndices(ctx, request.Param("index"), options,
                                  /*searches=*/false, out, writer);
}

connector::EsReadIndex ResolveReadIndex(RequestContext& ctx,
                                        std::string_view name) {
  connector::EsReadIndex index;
  auto& context = *ctx.Connection().context;
  context.RunFunctionInTransaction([&] {
    index =
      connector::ResolveEsReadIndex(catalog::SessionLookup(context), name);
  });
  return index;
}

void ReadFieldTypes(RequestContext& ctx, SearchTarget& target) {
  auto& context = *ctx.Connection().context;
  context.RunFunctionInTransaction([&] {
    const auto lookup = catalog::SessionLookup(context);
    auto table =
      connector::FindEsTable(lookup, target.index, catalog::AclMode::NoRights);
    if (!table) {
      auto read = connector::ResolveEsReadIndex(lookup, target.index);
      target.index = std::move(read.index);
      target.filters = std::move(read.filters);
      target.oid = read.oid;
      table =
        connector::GetEsTable(lookup, target.index, catalog::AclMode::NoRights);
    }
    target.fields = FieldTypesOf(*table);
  });
}

bool RetriesConflict(RequestContext& ctx, duckdb::QueryResult& result,
                     int attempt, std::string_view index,
                     absl::Duration& wait_left) {
  constexpr int kAttempts = 256;
  constexpr int kAttemptsPerWait = 32;
  if (!result.HasError() || attempt == kAttempts) {
    return false;
  }
  const auto code = connector::ResultErrcode(result);
  if (code != ERRCODE_T_R_SERIALIZATION_FAILURE &&
      code != ERRCODE_OBJECT_IN_USE) {
    return false;
  }
  auto& context = *ctx.Connection().context;
  connector::AwaitEsMapping(context, index);
  // A commit on a slow disk outlasts any number of attempts.
  if (attempt % kAttemptsPerWait == 0) {
    connector::AwaitEsCommits();
  }
  return attempt == 1 || connector::AwaitEsConflict(context, index, wait_left);
}

QueryTask ReadDocuments(RequestContext& ctx, DocumentsRead read) {
  // The text for more is small next to reading them.
  constexpr size_t kMaxPrepared = 1024;
  const auto sql = [&](std::string_view ids) {
    return absl::StrCat("SELECT ", read.columns, " FROM \"es\".",
                        SqlIdentifier(read.index), " AS ",
                        SqlIdentifier(connector::kEsRow), " WHERE \"_id\" IN (",
                        ids, ")");
  };
  if (read.once || read.ids.size() > kMaxPrepared) {
    const auto text = sql(
      absl::StrJoin(read.ids, ",", [](std::string* out, std::string_view id) {
        absl::StrAppend(out, SqlLiteral(id));
      }));
    co_return co_await ctx.RunQuery(text, false);
  }
  // A statement serves every count up to its own: the last id repeats.
  const auto count = std::bit_ceil(read.ids.size());
  const auto prepared =
    PrepareCached(ctx, PreparedSlotId::EsDocuments,
                  absl::StrCat(count, ":", read.columns, ":", read.index),
                  [&](duckdb::Connection& connection) {
                    RefuseAlias(*connection.context, read.index);
                    std::string parameters{"$1"};
                    for (size_t i = 2; i <= count; ++i) {
                      absl::StrAppend(&parameters, ",$", i);
                    }
                    return connection.Prepare(sql(parameters));
                  });
  if (prepared.error) {
    co_return std::make_unique<duckdb::QueryResult>(*prepared.error);
  }
  std::vector<duckdb::Value> values;
  values.reserve(count);
  try {
    for (const auto id : read.ids) {
      values.emplace_back(id);
    }
  } catch (const std::exception& ex) {
    co_return std::make_unique<duckdb::QueryResult>(duckdb::ErrorData{ex});
  }
  values.resize(count, values.back());
  co_return co_await ctx.RunPrepared(*prepared.statement, std::move(values));
}

template<typename Execute>
QueryTask IndexReader::Retry(Execute execute, std::string_view index) {
  auto result = co_await execute();
  for (int attempt = 1;
       RetriesConflict(_ctx, *result, attempt, index, _wait_left); ++attempt) {
    result = co_await execute();
  }
  if (!result->HasError()) {
    co_return result;
  }
  if ((index.empty() || index != _name) && _left != 0 &&
      connector::ResultErrcode(*result) == ERRCODE_UNDEFINED_TABLE) {
    _restarts = true;
  } else {
    WriteSqlError(_writer, result->GetErrorObject(), index);
  }
  co_return nullptr;
}

QueryTask IndexReader::Run(std::string_view sql, std::string_view index,
                           bool writes) {
  co_return co_await Retry([&] { return _ctx.RunQuery(sql, writes); }, index);
}

QueryTask IndexReader::Run(const DocumentsRead& read) {
  co_return co_await Retry([&] { return ReadDocuments(_ctx, read); },
                           read.index);
}

bool IndexReader::TakeRestart() {
  --_left;
  return std::exchange(_restarts, false);
}

bool IndexReader::RestartsIfReplaced(duckdb::idx_t oid) {
  if (oid == 0 || _left == 0) {
    return false;
  }
  try {
    _restarts = ResolveReadIndex(_ctx, _name).oid != oid;
  } catch (const std::exception&) {
    _restarts = true;
  }
  return _restarts;
}

void SearchNearest(SearchTarget& target) {
  auto& spec = target.spec;
  const auto& nearest = *spec.nearest;
  if (nearest.distance.empty()) {
    return;
  }
  const auto top = [](std::string_view columns, std::string_view from,
                      int64_t limit) {
    return absl::StrCat("(SELECT ", columns, " FROM ", from, " ORDER BY ",
                        kDistanceColumn, " LIMIT ", limit, ")");
  };
  auto relation =
    top(absl::StrCat("*, ", nearest.distance, " AS ", kDistanceColumn),
        absl::StrCat(
          SearchRelation(target), spec.where.MatchesAll() ? "" : " WHERE ",
          spec.where.MatchesAll() ? "" : spec.where.Sql(UseOf(spec))),
        nearest.candidates);
  spec.relation = nearest.candidates > nearest.k
                    ? top("*", absl::StrCat(relation, " AS t"), nearest.k)
                    : std::move(relation);
  spec.where = nearest.condition;
}

// match queries plan only against the inverted index relation; the index
// snapshot also gives them ES refresh visibility. Filter-only queries scan
// the table.
std::string SearchRelation(const SearchTarget& target) {
  if (!target.spec.relation.empty()) {
    return target.spec.relation;
  }
  return absl::StrCat(
    "\"es\".",
    SqlIdentifier(target.spec.uses_match || target.spec.Ranks()
                    ? absl::StrCat(target.index, connector::kEsTextIndexSuffix)
                    : target.index));
}

bool ApplyFilters(SearchTarget& target, HttpResponseWriter& writer) {
  if (target.filters.empty()) {
    return true;
  }
  std::vector<Filter> filters;
  if (!TranslateFilters(target.filters, *target.fields, target.spec, filters,
                        writer)) {
    return false;
  }
  auto& spec = target.spec;
  auto& where = spec.where;
  std::erase_if(
    filters, [](const Filter& filter) { return filter.where.MatchesNone(); });
  if (filters.empty()) {
    where = Condition::None();
    spec.optional = {};
    spec.score_sql.clear();
    spec.index_score = IndexScore::None;
    spec.best = {};
    spec.uses_match = false;
  }
  if (where.MatchesNone() || absl::c_any_of(filters, [](const Filter& filter) {
        return filter.where.MatchesAll();
      })) {
    return true;
  }
  const bool indexed = absl::c_all_of(filters, &Filter::indexed);
  std::vector<Condition> options;
  options.reserve(filters.size());
  for (auto& filter : filters) {
    options.push_back(indexed ? std::move(filter.where)
                              : FilterCondition(target, filter));
  }
  const auto any = Condition::Any(options);
  where = Condition::All({where, indexed ? any.Hidden() : any.OnColumns()});
  spec.uses_match |= indexed && absl::c_any_of(filters, &Filter::uses_match);
  return true;
}

Condition FilterCondition(const SearchTarget& target, const Filter& filter) {
  return filter.uses_match ? InText(target.index, filter.where) : filter.where;
}

std::vector<const SearchTarget*> Matching(
  const std::vector<SearchTarget>& targets) {
  std::vector<const SearchTarget*> matching;
  matching.reserve(targets.size());
  for (const auto& target : targets) {
    if (!target.spec.where.MatchesNone()) {
      matching.push_back(&target);
    }
  }
  if (matching.empty()) {
    matching.push_back(&targets.front());
  }
  return matching;
}

bool RefusesTogether(const std::vector<SearchTarget>& targets,
                     HttpResponseWriter& writer) {
  if (targets.front().spec.collapse && RefusesCollapse(targets, writer)) {
    return true;
  }
  if (targets.size() < 2) {
    return false;
  }
  const auto refuse = [&](std::string_view reason) {
    WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
               reason);
    return true;
  };
  const auto& spec = targets.front().spec;
  if (spec.searches_nearest) {
    return refuse("[knn] over several indices is not supported yet");
  }
  for (size_t i = 0; i < spec.sort_fields.size(); ++i) {
    const auto& field = spec.sort_fields[i].name;
    const auto column = SortedColumn(targets, i);
    if (!column.everywhere) {
      WriteError(
        writer, HttpStatus::BadRequest, "query_shard_exception",
        absl::StrCat("No mapping found for [", field, "] in order to sort on"));
      return true;
    }
    if (!column.compatible) {
      return refuse(absl::StrCat(
        "Can't sort on field [", field,
        "]; the field has incompatible sort types across the indices"));
    }
    if (!spec.after.MatchesAll() && !column.cast.empty()) {
      return refuse(absl::StrCat(
        "[search_after] on the field [", field,
        "], whose type differs between the indices, is not supported yet"));
    }
  }
  return absl::c_any_of(spec.aggs, [&](const Aggregation& agg) {
    return RefusesAggregation(targets, agg, writer);
  });
}

std::string From(const SearchTarget& target, Condition::Use use,
                 std::initializer_list<const Condition*> conditions) {
  auto sql = absl::StrCat(" FROM ", SearchRelation(target), " AS t");
  std::string_view separator = " WHERE ";
  for (const auto* const condition : conditions) {
    if (condition && !condition->MatchesAll()) {
      absl::StrAppend(&sql, separator, "(", condition->Sql(use), ")");
      separator = " AND ";
    }
  }
  return sql;
}

std::string ExplanationColumns(const SearchRequest& spec) {
  return absl::StrCat(
    TotalScoreSql(spec.index_score, spec.score_sql), " AS \"_score\", ",
    spec.Ranks() ? "ts_explain_json(ts_explain(t.tableoid))" : "''",
    " AS \"_explanation\", (",
    spec.score_sql.empty() ? "0" : std::string_view{spec.score_sql},
    ")::FLOAT AS \"_constant\"");
}

bool RanksByScore(const std::vector<SearchTarget>& targets) {
  return targets.front().spec.sort_fields.empty() &&
         (AnyVaries(targets) || ConstantsDiffer(targets));
}

bool ReadsScores(const std::vector<SearchTarget>& targets) {
  return targets.front().spec.sort_fields.empty() &&
         (RanksByScore(targets) ||
          absl::c_any_of(targets, [](const SearchTarget& target) {
            return target.spec.Ranks();
          }));
}

bool Explains(const std::vector<SearchTarget>& targets) {
  return targets.front().spec.explain &&
         absl::c_any_of(targets, [](const SearchTarget& target) {
           return target.spec.Ranks() || target.spec.Varies();
         });
}

RankedRows RowsToRank(const std::vector<SearchTarget>& targets) {
  const auto& spec = targets.front().spec;
  if (spec.size > 0 && ReadsScores(targets)) {
    return {.limit = spec.from + spec.size, .skipped = spec.from};
  }
  return {.offset = spec.from, .limit = spec.size};
}

Condition BestHits(const std::vector<SearchTarget>& targets) {
  const auto& spec = targets.front().spec;
  return targets.size() == 1 && RanksByScore(targets) && !spec.collapse
           ? spec.best
           : Condition{};
}

// Query-then-fetch, like ES: rank by score/sort WITHOUT projecting _source
// (TOP_N sits above the scan, so projecting _source here would materialize the
// stored doc for EVERY match before the limit prunes -- seconds for a common
// term). _source is fetched for the final page only.
std::string RankSql(const std::vector<SearchTarget>& targets,
                    const RankedRows& rows, const Condition& only) {
  const bool several = targets.size() > 1;
  // Relevance order: real BM25 over the index scan (pushes TopK down);
  // explicit field sorts render null scores like ES. A score all hits share
  // needs no order.
  const bool relevance = RanksByScore(targets);
  const bool explains = Explains(targets);
  const bool scores = ReadsScores(targets);
  const bool asks = scores || absl::c_any_of(targets.front().spec.sort_fields,
                                             [](const SortField& field) {
                                               return field.is_score;
                                             });
  const auto rank = [&](const SearchTarget& target) {
    const auto& spec = target.spec;
    std::string sql = "SELECT ";
    if (spec.collapse) {
      absl::StrAppend(&sql, "DISTINCT ON (", spec.collapse->column, ") ");
    }
    absl::StrAppend(&sql, "\"_id\"", SortColumns(targets, target));
    if (explains) {
      absl::StrAppend(&sql, ", ", ExplanationColumns(spec));
    } else if (scores) {
      absl::StrAppend(&sql, ", ",
                      TotalScoreSql(spec.index_score, spec.score_sql),
                      " AS \"_score\"");
    }
    if (spec.collapse && several) {
      absl::StrAppend(
        &sql, ", ", Cast(spec.collapse->column, CollapsedColumn(targets).cast),
        " AS \"_group\", rowid AS \"_row\"");
    }
    absl::StrAppend(
      &sql,
      From(target, asks ? Condition::Use::Score : UseOf(spec),
           {&spec.where, asks ? &spec.optional : nullptr, &spec.after, &only}));
    if (relevance) {
      absl::StrAppend(&sql, " ORDER BY \"_score\" DESC, \"_id\"");
    } else if (spec.collapse) {
      // Another page has to find the same hit for a value.
      const auto order = OrderBy(spec, several);
      absl::StrAppend(&sql, order, order.empty() ? " ORDER BY " : ", ",
                      "rowid");
    } else {
      absl::StrAppend(&sql, OrderBy(spec, several));
    }
    return sql;
  };
  const auto& spec = targets.front().spec;
  const auto page =
    absl::StrCat(" LIMIT ", rows.limit, " OFFSET ", rows.offset);
  if (!several) {
    return absl::StrCat(rank(targets.front()), page);
  }
  std::string sql = spec.collapse ? "SELECT DISTINCT ON (\"_group\") * FROM ("
                                  : "SELECT * FROM (";
  auto matching = Matching(targets);
  if (spec.size == 0) {
    matching.resize(1);
  }
  for (const auto* target : matching) {
    absl::StrAppend(&sql, target == matching.front() ? "" : " UNION ALL ",
                    "SELECT *, ", target - targets.data(),
                    "::BIGINT AS \"_ordinal\" FROM (", rank(*target), " LIMIT ",
                    rows.offset + rows.limit, ") AS r");
  }
  absl::StrAppend(&sql, ") AS t");
  if (!spec.sort_fields.empty()) {
    absl::StrAppend(&sql, OrderBy(spec, true), ", \"_ordinal\"");
  } else if (relevance) {
    absl::StrAppend(&sql, " ORDER BY \"_score\"");
    if (ConstantsDiffer(targets)) {
      absl::StrAppend(&sql, " + CASE \"_ordinal\"");
      for (const auto* target : matching) {
        absl::StrAppend(&sql, " WHEN ", target - targets.data(), " THEN ",
                        NumberSql(target->spec.score));
      }
      absl::StrAppend(&sql, " END");
    }
    absl::StrAppend(&sql, " DESC, \"_ordinal\", \"_id\"");
  }
  if (spec.collapse && !relevance) {
    absl::StrAppend(&sql,
                    spec.sort_fields.empty() ? " ORDER BY \"_ordinal\"" : "",
                    ", \"_row\"");
  }
  return absl::StrCat(sql, page);
}

std::string CountSql(const std::vector<SearchTarget>& targets) {
  if (targets.size() == 1) {
    return absl::StrCat("SELECT count(*)", From(targets.front()));
  }
  std::string sql = "SELECT sum(c)::BIGINT FROM (";
  const auto matching = Matching(targets);
  for (const auto* target : matching) {
    absl::StrAppend(&sql, target == matching.front() ? "" : " UNION ALL ",
                    "SELECT count(*) AS c", From(*target));
  }
  return absl::StrCat(sql, ") AS t");
}

AggregationSource AggregationInput(const std::vector<SearchTarget>& targets,
                                   size_t agg) {
  const auto& request = targets.front().spec.aggs[agg];
  const auto kind = request.kind;
  const auto& field = request.field;
  const auto& column = request.column;
  const auto rows = [&](auto select) {
    std::string sql;
    for (const auto* target : Matching(targets)) {
      absl::StrAppend(&sql, sql.empty() ? "(" : " UNION ALL ",
                      select(*target, target->spec.aggs[agg]));
    }
    return absl::StrCat(sql, ") AS t");
  };
  if (kind == Aggregation::Kind::kFilters) {
    return {rows([](const SearchTarget& target, const Aggregation& each) {
      return absl::StrCat("SELECT ", FilterFlags(target, each), From(target));
    })};
  }
  if (kind == Aggregation::Kind::kMissing ||
      kind == Aggregation::Kind::kFilter) {
    if (targets.size() == 1) {
      return {
        absl::StrCat(SearchRelation(targets.front()), " AS t"),
        CountedBy(targets.front(), request).Sql(UseOf(targets.front().spec))};
    }
    return {rows([](const SearchTarget& target, const Aggregation& each) {
      const auto counted = CountedBy(target, each);
      return absl::StrCat("SELECT 1",
                          From(target, UseOf(target.spec), {&counted}));
    })};
  }
  if (targets.size() == 1) {
    return {absl::StrCat(SearchRelation(targets.front()), " AS t"),
            targets.front().spec.where.Sql(UseOf(targets.front().spec)), column,
            AggregatedType(TypeIn(targets.front(), field))};
  }
  const auto common = FindColumn(targets, field);
  const auto cast = kind == Aggregation::Kind::kValueCount
                      ? std::string_view{"VARCHAR"}
                      : common.cast;
  std::string sql;
  for (const auto* target : Matching(targets)) {
    if (!TypeIn(*target, field).empty()) {
      absl::StrAppend(&sql, sql.empty() ? "(" : " UNION ALL ", "SELECT ",
                      Cast(target->spec.aggs[agg].column, cast),
                      " AS \"_value\"", From(*target));
    }
  }
  if (sql.empty()) {
    absl::StrAppend(
      &sql, "(SELECT NULL::",
      kind == Aggregation::Kind::kDateHistogram ? "TIMESTAMP" : "DOUBLE",
      " AS \"_value\" WHERE FALSE");
  }
  return {absl::StrCat(sql, ") AS t"), "TRUE", "\"_value\"",
          AggregatedType(common.type)};
}

}  // namespace sdb::network::http::es
