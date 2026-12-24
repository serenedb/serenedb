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

#include <cstdint>
#include <iresearch/utils/containers/node_hash_map.hpp>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "connector/functions/es_alias.h"
#include "network/http/es/common.h"
#include "network/http/es/source_filter.h"
#include "network/http/request.h"
#include "network/http/response_writer.h"

namespace sdb::network::http::es {

// What a query on an unmapped field translates to.
inline constexpr std::string_view kMatchNone = "FALSE";

// Field name -> ES type, from the index mapping. Translation is type-aware:
// text fields query through the inverted index, everything else through
// plain predicates, unmapped fields match nothing (like ES). "_id" is
// implicitly a keyword.
struct FieldType {
  std::string type;
  // Set for a field that isn't read as its own column: a `keyword` subfield,
  // whose column is the parent's, or a field with an ignore_above.
  std::string column;
  std::string ignore_above;
};

using FieldTypes = irs::containers::NodeHashMap<std::string, FieldType>;

// Parses es_mapping() output ({"properties":{"f":{"type":"text"},...}}).
bool ParseFieldTypes(std::string_view mappings_json, FieldTypes& out);

// A query that only selects documents.
struct Filter {
  std::string where;
  bool uses_match = false;
};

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
    kStats,
    kMissing,
    kFilter,
    kFilters,
  };
  enum class Buckets {
    kKeyed,
    kListed,
    kAnonymous,
  };
  struct Bucket {
    std::string key;
    Filter filter;
  };
  std::string name;
  Kind kind;
  std::string type;  // as the request names it
  std::string field;
  std::string column;  // the field as SQL
  // date_histogram: the date_trunc unit resolved from calendar_interval.
  std::string interval;
  // terms only.
  int64_t size = 10;
  // filter and filters.
  std::vector<Bucket> filters;
  std::optional<std::string> other;  // the key of the bucket for the rest
  Buckets buckets = Buckets::kKeyed;
};

// A value that a hit shows under `fields`.
struct HitField {
  std::string name;
  std::string sql;
  // Set for a field with an ignore_above: its name in the document.
  std::string ignoring;
  std::string_view type;
  bool doc_value = false;
  bool epoch_millis = false;
};

// A track_total_hits that counts every hit.
inline constexpr int64_t kAllHits = std::numeric_limits<int32_t>::max();
inline constexpr int64_t kDefaultTotalHits = 10000;

struct SortField {
  std::string name;
  std::string column;  // the field as SQL
  std::string shown;   // the value to return, as SQL
  // The value a document without the field sorts by, as JSON.
  std::string_view missing;
  bool is_score = false;
  bool descending = false;
  bool by_millisecond = false;
};

// A parsed _search/_count request body, translated to SQL fragments. The
// query subset: match_all, match (operator and/or), match_phrase, term,
// range, bool (must/filter/should/must_not, minimum_should_match 0/1); plus
// size, from, sort, _source and flat aggs (terms, date_histogram,
// min/max/avg/sum/value_count/cardinality).
//
// match clauses become @@ ts_tokenize/plainto_tsquery predicates, which only
// plan on a relation with the inverted index -- the caller must target
// "<index>$text" when uses_match is set. A should group mixing match and
// filter clauses is rejected: the planner claims OR groups all-or-nothing,
// and an unclaimed @@ throws at runtime.
struct SearchRequest {
  std::string where;  // translated query, empty = match_all
  std::string after;  // search_after as a predicate, empty = none
  // The raw "query" JSON, byte-exact; a scroll id carries it so every page
  // re-translates instead of round-tripping SQL through the client.
  std::string query_raw;
  // In order; also appended to the SELECT list so the handler can emit per-hit
  // "sort" arrays.
  std::vector<SortField> sort_fields;
  std::vector<Aggregation> aggs;
  int64_t size = 10;
  int64_t from = 0;
  // How many hits the total counts, -1 = there is no total.
  std::optional<int64_t> total_up_to;
  std::string cursor;  // the raw "search_after"
  SourceFilter source;
  std::vector<HitField> hit_fields;
  std::optional<std::vector<std::string>> stored_fields;
  bool uses_match = false;
  bool explain = false;
  bool shows_id = true;
};

// Parses a _search body ('' = match_all) and the URL parameters, which win over
// it; a URL sort comes after the body's. plain_total = the total is wanted as a
// number. On failure writes the ES error envelope and returns false.
bool ParseSearchBody(std::string_view body, std::span<const HttpParam> query,
                     const FieldTypes& fields, bool plain_total,
                     SearchRequest& out, HttpResponseWriter& writer);

// Reads a _search body for no index in particular; the result is the error of
// one that is wrong for any index.
std::optional<EsError> ReadSearchBody(std::string_view body,
                                      std::span<const HttpParam> query,
                                      bool plain_total, SearchRequest& out);

// Translates a query container captured in query_raw (scroll continuation);
// '' = match_all. Fills where/uses_match only.
bool TranslateStoredQuery(std::string_view query_json, const FieldTypes& fields,
                          SearchRequest& out, HttpResponseWriter& writer);

// Translates a JSON array of queries.
bool TranslateFilters(std::string_view filters_json, const FieldTypes& fields,
                      std::vector<Filter>& out, HttpResponseWriter& writer);

// Why the query can't run on an index with the mappings; empty = it can.
std::string QueryError(std::string_view query, std::string_view mappings);

// Parses a _count body: only {"query": {...}} (or nothing) is legal; fills
// where/uses_match. On failure writes the error envelope and returns false.
bool ParseCountBody(std::string_view body, const FieldTypes& fields,
                    SearchRequest& out, HttpResponseWriter& writer);

struct MsearchItem {
  std::string index;
  connector::EsIndicesOptions options;
  std::string_view body;
};

// Parses the header and body lines of _msearch; index and options are the
// defaults.
bool ParseMsearchBody(std::string_view body, std::string_view index,
                      const connector::EsIndicesOptions& options,
                      std::vector<MsearchItem>& out,
                      HttpResponseWriter& writer);

struct MgetDoc {
  std::string index;
  std::string id;
  std::optional<SourceFilter> source;
  std::optional<std::vector<std::string>> stored_fields;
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
