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

#include <iresearch/common/types.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "network/http/es/source_filter.h"
#include "network/http/response_writer.h"

namespace sdb::network::http::es {

// Field name -> ES type, from the index mapping. Translation is type-aware:
// text fields query through the inverted index, everything else through
// plain predicates, unmapped fields match nothing (like ES). "_id" is
// implicitly a keyword.
using FieldTypes = irs::containers::FlatHashMap<std::string, std::string>;

// Parses es_mapping() output ({"properties":{"f":{"type":"text"},...}}).
bool ParseFieldTypes(std::string_view mappings_json, FieldTypes& out);

// One aggregation request; sub-aggregations are not supported.
struct Aggregation {
  enum class Kind {
    kTerms,
    kDateHistogram,
    kMin,
    kMax,
    kAvg,
    kSum,
    kValueCount,
    kCardinality,
  };
  std::string name;
  Kind kind;
  std::string field;
  // date_histogram: the date_trunc unit resolved from calendar_interval.
  std::string interval;
  // terms only.
  int64_t size = 10;
};

struct SortField {
  std::string column;  // the value to return, as SQL
  // The value a document without the field sorts by, as JSON.
  std::string_view missing;
  // Elasticsearch writes a float as itself here and as a double elsewhere.
  duckdb::LogicalTypeId as;
};

using LookupRows = std::vector<std::vector<std::string>>;

// Statements whose rows a translation needs. A parse that finds one missing
// adds it to wanted: run them and parse again.
struct Lookups {
  irs::containers::FlatHashMap<std::string, LookupRows> found;
  irs::containers::FlatHashSet<std::string> wanted;
};

// A parsed _search/_count request body, translated to SQL fragments. Full-text
// clauses become @@ predicates, which only plan on a relation with the inverted
// index: the caller must target "<index>$text" when uses_match is set.
struct SearchRequest {
  std::string index;  // set by the caller, before it parses a body
  Lookups lookups;
  // The clause that the URL asks for with q, as JSON; also set by the caller.
  std::string url_query;

  std::string where;  // translated query, empty = match_all
  // A condition every row passes, for the scores of optional clauses.
  std::string optional;
  // The score of a hit is BM25 where ranks is set, plus score, plus the SQL.
  std::string score_sql;
  double score = 1;
  bool ranks = false;
  bool has_min_score = false;
  std::string order_by;  // full ORDER BY clause, empty = none
  std::string after;     // search_after as a predicate, empty = none
  // The raw "query" JSON, byte-exact; a scroll id carries it so every page
  // re-translates instead of round-tripping SQL through the client.
  std::string query_raw;
  // Sort columns, in order; also appended to the SELECT list so the handler
  // can emit per-hit "sort" arrays.
  std::vector<SortField> sort_fields;
  std::vector<Aggregation> aggs;
  int64_t size = 10;
  int64_t from = 0;
  SourceFilter source;
  bool uses_match = false;
  bool explain = false;
};

// Parses a _search body ('' = match_all). On failure writes the ES error
// envelope and returns false.
bool ParseSearchBody(std::string_view body, const FieldTypes& fields,
                     SearchRequest& out, HttpResponseWriter& writer);

// Translates a query container captured in query_raw (scroll continuation);
// '' = match_all. Fills where/uses_match only.
bool TranslateStoredQuery(std::string_view query_json, const FieldTypes& fields,
                          SearchRequest& out, HttpResponseWriter& writer);

// The score of a row of the relation, called t: SearchRequest's ranks and
// score_sql.
std::string TotalScoreSql(bool ranks, std::string_view score);

// Parses a _count body: only {"query": {...}} (or nothing) is legal; fills
// where/uses_match. On failure writes the error envelope and returns false.
bool ParseCountBody(std::string_view body, const FieldTypes& fields,
                    std::string_view min_score,

                    SearchRequest& out, HttpResponseWriter& writer);

struct MsearchItem {
  std::string index;
  std::string_view body;
};

// Parses the header and body lines of _msearch; index is the default.
bool ParseMsearchBody(std::string_view body, std::string_view index,
                      std::vector<MsearchItem>& out,
                      HttpResponseWriter& writer);

struct MgetDoc {
  std::string index;
  std::string id;
  std::optional<SourceFilter> source;
};

// Parses the docs and ids of _mget; index is the default.
bool ParseMgetBody(std::string_view body, std::string_view index,
                   std::vector<MgetDoc>& out, HttpResponseWriter& writer);

// Parses a _delete_by_query body: a query, which is required, max_docs and
// conflicts.
bool ParseDeleteBody(std::string_view body, const FieldTypes& fields,
                     SearchRequest& out, std::optional<int64_t>& max_docs,
                     HttpResponseWriter& writer);

// Empty = valid, else why not.
std::string ConflictsError(std::string_view conflicts);

bool ParseExplainBody(std::string_view body, const FieldTypes& fields,
                      SearchRequest& out, HttpResponseWriter& writer);

}  // namespace sdb::network::http::es
