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

#include "network/http/es/indices.h"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>

#include <algorithm>
#include <iresearch/catalog/permissions.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <optional>
#include <utility>

#include "connector/functions/es.h"
#include "connector/functions/es_write.h"
#include "network/http/common.h"
#include "network/http/es/common.h"
#include "network/http/result_texts.h"

namespace sdb::network::http::es {
namespace {

std::string_view FieldType(const SearchTarget& target, std::string_view field) {
  if (field == "_id") {
    return "keyword";
  }
  const auto it = target.fields.find(field);
  return it == target.fields.end() ? std::string_view{} : it->second;
}

bool IsWhole(std::string_view type) {
  return type == "long" || type == "integer";
}

bool IsFloating(std::string_view type) {
  return type == "double" || type == "float";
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
  if (IsNumeric(lhs) && IsNumeric(rhs)) {
    return "DOUBLE";
  }
  return {};
}

struct FieldColumn {
  std::string_view cast;  // empty = as it is stored
  std::string_view type;  // of one of the indices, empty = unmapped
  bool compatible = true;
  bool everywhere = true;
};

FieldColumn FindColumn(const std::vector<SearchTarget>& targets,
                       std::string_view field) {
  FieldColumn column;
  for (const auto& target : targets) {
    const auto type = FieldType(target, field);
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

std::string Select(std::string_view field, std::string_view cast) {
  const auto column = SqlIdentifier(field);
  return cast.empty()
           ? column
           : absl::StrCat("CAST(", column, " AS ", cast, ") AS ", column);
}

std::string From(const SearchTarget& target) {
  return absl::StrCat(" FROM ", SearchRelation(target), " AS t",
                      target.spec.where.empty()
                        ? ""
                        : absl::StrCat(" WHERE ", target.spec.where));
}

bool RefusesAggregation(const std::vector<SearchTarget>& targets,
                        const Aggregation& agg, HttpResponseWriter& writer) {
  const auto column = FindColumn(targets, agg.field);
  if (absl::c_any_of(targets, [&](const SearchTarget& target) {
        return FieldType(target, agg.field) == "text";
      })) {
    WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
               absl::StrCat("aggregating the text field [", agg.field,
                            "] over several indices is not supported yet"));
    return true;
  }
  const bool agrees = [&] {
    switch (agg.kind) {
      case Aggregation::Kind::kValueCount:
        return true;
      case Aggregation::Kind::kCardinality:
        return column.compatible &&
               absl::c_none_of(targets, [&](const SearchTarget& target) {
                 const auto type = FieldType(target, agg.field);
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

}  // namespace

QueryTask RunSql(RequestContext& ctx, std::string_view sql,
                 HttpResponseWriter& writer, std::string_view index) {
  auto result = co_await ctx.RunQuery(sql, false);
  if (result->HasError()) {
    WriteSqlError(writer, result->GetErrorObject(), index);
    co_return nullptr;
  }
  co_return std::move(result);
}

bool ReadFlag(const HttpRequest& request, std::string_view name, bool& out,
              HttpResponseWriter& writer) {
  const auto it = absl::c_find_if(
    request.query, [&](const HttpParam& param) { return param.name == name; });
  if (it == request.query.end()) {
    return true;
  }
  if (it->value != "true" && it->value != "false" && !it->value.empty()) {
    WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
               absl::StrCat("Failed to parse value [", it->value, "] of [",
                            name, "] as only [true] or [false] are allowed."));
    return false;
  }
  out = it->value != "false";
  return true;
}

bool IndicesOptions(const HttpRequest& request, std::string& out,
                    HttpResponseWriter& writer) {
  bool ignore_unavailable = false;
  bool allow_no_indices = true;
  if (!ReadFlag(request, "ignore_unavailable", ignore_unavailable, writer) ||
      !ReadFlag(request, "allow_no_indices", allow_no_indices, writer)) {
    return false;
  }
  bool expand = true;
  if (const auto wanted = request.Query("expand_wildcards"); !wanted.empty()) {
    expand = false;
    for (const std::string_view state : absl::StrSplit(wanted, ',')) {
      if (state == "open" || state == "all") {
        expand = true;
      } else if (state == "none") {
        expand = false;
      } else if (state != "closed" && state != "hidden") {
        WriteError(
          writer, HttpStatus::BadRequest, "illegal_argument_exception",
          absl::StrCat("No valid expand wildcard value [", state, "]"));
        return false;
      }
    }
  }
  if (ignore_unavailable || !allow_no_indices || !expand) {
    absl::StrAppend(
      &out, absl::StrJoin({ignore_unavailable, allow_no_indices, expand}, "",
                          [](std::string* list, bool flag) {
                            absl::StrAppend(list, flag ? ", true" : ", false");
                          }));
  }
  return true;
}

yaclib::Task<bool> FetchIndices(RequestContext& ctx, const HttpRequest& request,
                                std::vector<FoundIndex>& out,
                                HttpResponseWriter& writer) {
  std::string options;
  if (!IndicesOptions(request, options, writer)) {
    co_return false;
  }
  const auto result = co_await RunSql(
    ctx,
    absl::StrCat("CALL sdb_es_indices(", SqlLiteral(request.Param("index")),
                 options, ")"),
    writer);
  if (!result) {
    co_return false;
  }
  const ColumnTexts names{*result, 0, CellText::kSqlText};
  const ColumnTexts mappings{*result, 1, CellText::kSqlText};
  out.reserve(names.size());
  for (size_t row = 0; row < names.size(); ++row) {
    out.emplace_back(std::string{names[row]}, std::string{mappings[row]});
  }
  co_return true;
}

std::string ResolveReadIndex(RequestContext& ctx, std::string_view name,
                             HttpResponseWriter& writer) {
  std::string index;
  try {
    auto& context = *ctx.Connection().context;
    context.RunFunctionInTransaction([&] {
      duckdb::CatalogEntryRetriever retriever{context, duckdb::Role(context)};
      index = connector::ResolveEsReadIndex(retriever, name);
    });
  } catch (const std::exception& ex) {
    WriteSqlError(writer, duckdb::ErrorData{ex});
  }
  return index;
}

QueryTask IndexReader::Run(std::string_view sql, std::string_view index) {
  auto result = co_await _ctx.RunQuery(sql, false);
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

bool IndexReader::TakeRestart() {
  --_left;
  return std::exchange(_restarts, false);
}

// match queries plan only against the inverted index relation; the index
// snapshot also gives them ES refresh visibility. Filter-only queries scan
// the table.
std::string SearchRelation(const SearchTarget& target) {
  return absl::StrCat(
    "\"es\".",
    SqlIdentifier(target.spec.uses_match
                    ? absl::StrCat(target.index, connector::kEsTextIndexSuffix)
                    : target.index));
}

std::vector<const SearchTarget*> Matching(
  const std::vector<SearchTarget>& targets) {
  std::vector<const SearchTarget*> matching;
  matching.reserve(targets.size());
  for (const auto& target : targets) {
    if (target.spec.where != kMatchNone) {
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
  if (targets.size() < 2) {
    return false;
  }
  const auto refuse = [&](std::string_view reason) {
    WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
               reason);
    return true;
  };
  const auto& spec = targets.front().spec;
  for (const auto& field : spec.sort_fields) {
    const auto column = FindColumn(targets, field);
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
  }
  const auto matching = Matching(targets);
  if (spec.size > 0 && (spec.order_by.empty() || spec.explain) &&
      absl::c_any_of(matching, [&](const SearchTarget* target) {
        return target->spec.uses_match != matching.front()->spec.uses_match;
      })) {
    return refuse(
      "scoring a query that is full-text in some of the indices and exact in "
      "others is not supported yet");
  }
  return absl::c_any_of(spec.aggs, [&](const Aggregation& agg) {
    return RefusesAggregation(targets, agg, writer);
  });
}

// Query-then-fetch, like ES: rank by score/sort WITHOUT projecting _source
// (TOP_N sits above the scan, so projecting _source here would materialize the
// stored doc for EVERY match before the limit prunes -- seconds for a common
// term). _source is fetched for the final page only.
std::string RankSql(const std::vector<SearchTarget>& targets) {
  const bool several = targets.size() > 1;
  const auto rank = [&](const SearchTarget& target) {
    const auto& spec = target.spec;
    // Relevance order: real BM25 over the index scan (pushes TopK down);
    // explicit field sorts render null scores like ES.
    const bool relevance = spec.uses_match && spec.order_by.empty();
    const bool explains = spec.explain && spec.uses_match;
    std::string sql = "SELECT \"_id\"";
    for (const auto& field : spec.sort_fields) {
      absl::StrAppend(
        &sql, ", ",
        Select(field, several ? FindColumn(targets, field).cast : ""));
    }
    if (relevance) {
      absl::StrAppend(&sql, ", BM25(t.tableoid) AS \"_score\"");
    } else if (explains) {
      absl::StrAppend(&sql, ", BM25(t.tableoid) AS \"_explained_score\"");
    }
    if (explains) {
      absl::StrAppend(
        &sql, ", ts_explain_json(ts_explain(t.tableoid)) AS \"_explanation\"");
    }
    absl::StrAppend(&sql, From(target));
    if (relevance) {
      absl::StrAppend(&sql, " ORDER BY \"_score\" DESC, \"_id\"");
    } else if (!spec.order_by.empty()) {
      absl::StrAppend(&sql, " ORDER BY ", spec.order_by);
    }
    return sql;
  };
  const auto& spec = targets.front().spec;
  const auto page = absl::StrCat(" LIMIT ", spec.size, " OFFSET ", spec.from);
  if (!several) {
    return absl::StrCat(rank(targets.front()), page);
  }
  std::string sql = "SELECT * FROM (";
  auto matching = Matching(targets);
  if (spec.size == 0) {
    matching.resize(1);
  }
  for (const auto* target : matching) {
    absl::StrAppend(&sql, target == matching.front() ? "" : " UNION ALL ",
                    "SELECT *, ", target - targets.data(),
                    "::BIGINT AS \"_ordinal\" FROM (", rank(*target), " LIMIT ",
                    spec.from + spec.size, ") AS r");
  }
  absl::StrAppend(&sql, ") AS t");
  if (!spec.order_by.empty()) {
    absl::StrAppend(&sql, " ORDER BY ", spec.order_by, ", \"_ordinal\"");
  } else if (matching.front()->spec.uses_match) {
    absl::StrAppend(&sql, " ORDER BY \"_score\" DESC, \"_ordinal\", \"_id\"");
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
                                   const Aggregation& agg) {
  if (targets.size() == 1) {
    return {SearchRelation(targets.front()), targets.front().spec.where};
  }
  const auto column = FindColumn(targets, agg.field);
  const auto cast = agg.kind == Aggregation::Kind::kValueCount
                      ? std::string_view{"VARCHAR"}
                      : column.cast;
  std::string sql;
  for (const auto* target : Matching(targets)) {
    if (!FieldType(*target, agg.field).empty()) {
      absl::StrAppend(&sql, sql.empty() ? "(" : " UNION ALL ", "SELECT ",
                      Select(agg.field, cast), From(*target));
    }
  }
  if (sql.empty()) {
    absl::StrAppend(
      &sql, "(SELECT NULL::",
      agg.kind == Aggregation::Kind::kDateHistogram ? "TIMESTAMP" : "DOUBLE",
      " AS ", SqlIdentifier(agg.field), " WHERE FALSE");
  }
  return {absl::StrCat(sql, ") AS t"), {}};
}

}  // namespace sdb::network::http::es
