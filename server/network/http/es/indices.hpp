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

#pragma once

#include <absl/functional/function_ref.h>
#include <absl/time/clock.h>
#include <absl/time/time.h>

#include <initializer_list>
#include <iresearch/main/query_result.hpp>
#include <memory>
#include <string>
#include <string_view>
#include <vector>
#include <yaclib/coro/task.hpp>

#include "connector/functions/es_alias.hpp"
#include "connector/functions/es_mapping.hpp"
#include "network/http/es/dsl.hpp"
#include "network/http/handler.hpp"
#include "network/http/request.hpp"
#include "network/http/response_writer.hpp"
#include "utils/json_builder.hpp"

namespace sdb::network::http::es {

using QueryTask = yaclib::Task<std::unique_ptr<duckdb::QueryResult>>;

// A failed statement has already been written out as an ES error envelope when
// this resolves null.
QueryTask RunSql(RequestContext& ctx, std::string_view sql,
                 HttpResponseWriter& writer, std::string_view index = {});

// Whether to run a statement again that lost to another transaction, which left
// nothing of it.
bool RetriesConflict(RequestContext& ctx, duckdb::QueryResult& result,
                     int attempt, std::string_view index,
                     absl::Duration& wait_left);

struct FoundIndex {
  std::string index;
  std::string mappings;
  std::string filters;  // as in connector::EsIndex
};

// The indices an expression names; searches = with the mappings that
// ParseFieldTypes() reads. False = the error is written.
yaclib::Task<bool> FetchIndices(RequestContext& ctx,
                                std::string_view expression,
                                const connector::EsIndicesOptions& options,
                                bool searches, std::vector<FoundIndex>& out,
                                HttpResponseWriter& writer);

// The same for the request's path and options.
yaclib::Task<bool> FetchIndices(RequestContext& ctx, const HttpRequest& request,
                                std::vector<FoundIndex>& out,
                                HttpResponseWriter& writer);

// Reads an expand_wildcards; empty = valid, else why not.
std::string ReadWildcards(std::string_view states,
                          connector::EsIndicesOptions& out);

// False = the error is written.
bool ReadIndicesOptions(const HttpRequest& request,
                        connector::EsIndicesOptions& out,
                        HttpResponseWriter& writer);

// The arguments that follow the index expression in SQL.
std::string OptionArguments(const connector::EsIndicesOptions& options);

// What an alias stands for.
connector::EsReadIndex ResolveReadIndex(RequestContext& ctx,
                                        std::string_view name);

// Reads the indices a request resolved to. An index that is gone although the
// request didn't name it was replaced behind its alias: the request starts
// over instead of failing.
// The documents with these ids, in any order. The columns see each of them as
// kEsRow.
struct DocumentsRead {
  std::string_view index;
  std::string_view columns;
  std::span<const std::string_view> ids;
  // The columns have values of the request, so another one can't use the
  // statement again.
  bool once = false;
};

// The result can be an error.
QueryTask ReadDocuments(RequestContext& ctx, DocumentsRead read);

class IndexReader {
 public:
  IndexReader(RequestContext& ctx, std::string_view name,
              HttpResponseWriter& writer)
    : _ctx{ctx}, _writer{writer}, _name{name} {}

  // Resolves null after an error, or when the request starts over.
  QueryTask Run(std::string_view sql, std::string_view index,
                bool writes = false);
  QueryTask Run(const DocumentsRead& read);
  // Executes until there is no conflict with another transaction. The result
  // can be another error, which Accept() writes.
  QueryTask Retry(absl::FunctionRef<QueryTask()> execute,
                  std::string_view index);
  // Resolves null like Run().
  std::unique_ptr<duckdb::QueryResult> Accept(
    std::unique_ptr<duckdb::QueryResult> result, std::string_view index,
    bool can_restart = true);
  // For statements that can take long: one that lost to other transactions
  // three times runs again only for a while from now, then it is a conflict.
  void LimitReruns() {
    _reruns_until = absl::Now() + connector::kEsConflictWait;
  }
  bool TakeRestart();
  // For conflicts, over the whole request.
  absl::Duration& WaitLeft() { return _wait_left; }
  // For a document that isn't found: whether the request starts over because
  // its name stands for another index by now.
  bool RestartsIfReplaced(duckdb::idx_t oid);
  connector::EsClock& Clock() { return _clock; }

 private:
  RequestContext& _ctx;
  HttpResponseWriter& _writer;
  std::string_view _name;
  connector::EsClock _clock;
  int _left = 8;
  absl::Duration _wait_left = connector::kEsConflictWait;
  absl::Time _reruns_until = absl::InfiniteFuture();
  bool _restarts = false;
};

// Of the relation as the catalog has it, which includes changes of the own
// transaction. Kept until something the types come from changes.
std::shared_ptr<const FieldTypes> FieldTypesOf(
  const catalog::LocalRelation& table);

struct SearchTarget {
  std::string index;
  std::shared_ptr<const FieldTypes> fields;
  SearchRequest spec;
  std::string filters;    // as in connector::EsIndex
  duckdb::idx_t oid = 0;  // of the index behind an alias, for a single document
};

// Sets the fields of the target, whose index can be an alias: then it becomes
// the index behind it. Throws if there is none.
void ReadFieldTypes(RequestContext& ctx, SearchTarget& target);

// Narrows the translated query to the filters of the aliases. False = the error
// is written.
bool ApplyFilters(SearchTarget& target, HttpResponseWriter& writer);

std::string SearchRelation(const SearchTarget& target);

// Has the target read only the nearest neighbors that its kNN search finds
// among the documents of the query.
void SearchNearest(SearchTarget& target);

// FROM the relation as t, WHERE all the conditions hold. A null one is none.
std::string From(const SearchTarget& target, Condition::Use use,
                 std::initializer_list<const Condition*> conditions);

// The score of a hit, without the constant part that spec.score has, how
// it came about, and the part of it that isn't BM25.
std::string ExplanationColumns(const SearchRequest& spec);

// The targets a statement has to read: not those whose query matches nothing.
std::vector<const SearchTarget*> Matching(
  const std::vector<SearchTarget>& targets);

// Refuses what the indices can't answer together. True = the error is written.
bool RefusesTogether(const std::vector<SearchTarget>& targets,
                     HttpResponseWriter& writer);

// Whether the statement orders by a score, which otherwise all hits share,
// whether it reads the scores, and whether it explains them. The last two have
// the score follow the sort columns.
bool RanksByScore(const std::vector<SearchTarget>& targets);
bool ReadsScores(const std::vector<SearchTarget>& targets);
bool Explains(const std::vector<SearchTarget>& targets);

// The rows a ranking statement returns. A page of scored hits is read from the
// best one on, whose score is max_score.
struct RankedRows {
  int64_t offset = 0;
  int64_t limit = 0;
  int64_t skipped = 0;  // of the returned rows, in front of the page
};

RankedRows RowsToRank(const std::vector<SearchTarget>& targets);

// only = a condition on the hits.
std::string RankSql(const std::vector<SearchTarget>& targets,
                    const RankedRows& rows, const Condition& only);

// A condition whose hits, if they fill the page, are the page; every row =
// there is none.
Condition BestHits(const std::vector<SearchTarget>& targets);
std::string CountSql(const std::vector<SearchTarget>& targets);

// The filter as a condition for either relation of the index.
Condition FilterCondition(const SearchTarget& target, const Filter& filter);

struct FieldColumn {
  std::string_view cast;  // empty = as it is stored
  std::string_view type;  // of one of the indices, empty = unmapped
  bool compatible = true;
  bool everywhere = true;
};

// The type of the field in the index, empty = unmapped.
std::string_view TypeIn(const SearchTarget& target, std::string_view field);
bool IsWhole(std::string_view type);
// What the field is in all the indices together.
FieldColumn FindColumn(const std::vector<SearchTarget>& targets,
                       std::string_view field);
std::string Cast(std::string_view sql, std::string_view type);

// Of a statement that asks for no scores but those of a min_score.
Condition::Use UseOf(const SearchRequest& spec);
std::string From(const SearchTarget& target);

}  // namespace sdb::network::http::es
