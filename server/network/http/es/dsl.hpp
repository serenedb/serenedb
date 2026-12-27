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
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/containers/node_hash_map.hpp>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "connector/functions/es_alias.hpp"
#include "connector/functions/es_date_math.hpp"
#include "network/http/es/common.hpp"
#include "network/http/es/condition.hpp"
#include "network/http/es/highlight.hpp"
#include "network/http/es/histogram.hpp"
#include "network/http/es/source_filter.hpp"
#include "network/http/request.hpp"
#include "network/http/response_writer.hpp"

namespace sdb::network::http::es {

// Field name -> ES type, from the index mapping. Translation is type-aware:
// text fields query through the inverted index, everything else through
// plain predicates, unmapped fields match nothing (like ES). "_id" is
// implicitly a keyword.
struct FieldType {
  std::string type;
  // Set for a field that isn't read as its own column: a `keyword` subfield,
  // whose column is the parent's, or a field with an ignore_above.
  std::string column;
  std::string subfield;  // of a `text` subfield, its name
  std::string ignore_above;
  std::string format;
  bool store = false;
  std::string dictionary;     // of a text field
  double scaling_factor = 0;  // of a scaled_float
  // The field that an alias stands for.
  std::string target;
  // Of a constant_keyword.
  std::string value;
  // Of a dense_vector.
  std::string similarity;
  int64_t dims = 0;
  // For the text of a query and of a phrase, empty = as the one before.
  std::string search_dictionary;
  std::string quote_dictionary;
  std::string normalization;  // of a keyword
  bool indexed = false;       // by the inverted index
  bool doc_values = true;
  bool positions = true;
  std::string scorer;  // of its similarity, as SQL; empty = the default BM25
};

struct FieldTypes : irs::containers::NodeHashMap<std::string, FieldType> {
  // Elasticsearch caps from + size.
  int64_t max_result_window = 10000;
};

// Parses sdb_es_field_types() output
// ({"properties":{"f":{"type":"text"},...}}).
bool ParseFieldTypes(std::string_view mappings_json, FieldTypes& out);

// The BM25 that the index gives a hit.
enum class IndexScore : uint8_t {
  None,
  // The same for every hit.
  Constant,
  Varying,
  // The SQL of the score reads it, so it isn't added.
  Read,
};

// A query that only selects documents.
struct Filter {
  Condition where;
  bool uses_match = false;
  bool indexed = false;
};

struct Aggregation {
  enum class Kind {
    kTerms,
    kDateHistogram,
    kHistogram,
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
    kRange,
    kExtendedStats,
    kPercentiles,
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
  struct Order {
    std::string path;  // _count, _key or a metric inside the buckets
    bool descending;
  };
  // What a key has to be or must not be.
  struct KeyTest {
    bool excludes;
    bool regexp = false;
    std::string operand;  // SQL: a regular expression or a list of values
  };
  struct Range {
    std::string key;  // empty = made of the ends
    std::optional<double> from;
    std::optional<double> to;
  };
  std::string name;
  Kind kind;
  std::string type;  // as the request names it
  std::string field;
  std::string column;   // the field as SQL
  std::string missing;  // SQL for documents without a value, empty = none
  Histogram histogram;
  std::string format;  // of a date
  int64_t size = 10;   // of terms
  // 0 = the gaps between the buckets are buckets too.
  int64_t min_count = 1;
  std::vector<KeyTest> tests;
  std::vector<Order> order;  // equal ones are in the order of their keys
  // filter and filters.
  std::vector<Bucket> filters;
  std::optional<std::string> other;  // the key of the bucket for the rest
  Buckets buckets = Buckets::kKeyed;
  std::vector<Range> ranges;
  std::vector<double> percents;
  double sigma = 2;               // of extended_stats
  std::vector<Aggregation> aggs;  // inside each of its buckets
};

// A value that a hit shows under `fields`.
struct HitField {
  std::string name;
  std::string sql;
  // Set for a field with an ignore_above: its name in the document.
  std::string ignoring;
  std::string_view type;
  bool doc_value = false;
  std::optional<connector::EsDateFormat> format = {};  // of a date
};

// A track_total_hits that counts every hit.
inline constexpr int64_t kAllHits = std::numeric_limits<int32_t>::max();
inline constexpr int64_t kDefaultTotalHits = 10000;

struct SortField {
  std::string name;
  std::string column;              // the field as SQL
  std::string shown;               // the value to return, as SQL
  std::string unmapped_type = {};  // where the index has no such field
  // The value a document without the field sorts by, as JSON.
  std::string_view missing = {};
  bool is_score = false;
  bool descending = false;
  bool nulls_first = false;
  bool by_millisecond = false;
  bool nanos = false;  // a date_nanos
  bool is_distance = false;
  // For a date whose sort has a `format`.
  std::optional<connector::EsDateFormat> format = {};
};

// Shows only the best hit of those with the same value.
struct Collapse {
  std::string field;
  std::string column;  // as SQL, empty = the index has no such field
};

using LookupRows = std::vector<std::vector<std::string>>;

// Statements whose rows a translation needs. A parse that finds one missing
// adds it to wanted: run them and parse again.
struct Lookups {
  irs::containers::FlatHashMap<std::string, LookupRows> found;
  irs::containers::FlatHashSet<std::string> wanted;
};

// The column of a kNN search with the distance. No field has a dot in its name.
inline constexpr std::string_view kDistanceColumn = "\"knn.distance\"";

// A kNN search among the documents of the query.
struct Nearest {
  std::string distance;  // as SQL, empty = the field has no vectors
  Condition condition;   // on what is found
  int64_t k = 0;
  // How many documents the search has to consider for them.
  int64_t candidates = 0;
};

// A parsed _search/_count request body, translated to SQL fragments. Full-text
// clauses become @@ predicates, which only plan on a relation with the inverted
// index: the caller must target "<index>$text" when uses_match is set.
struct SearchRequest {
  std::string index;  // set by the caller, before it parses a body
  Lookups lookups;
  connector::EsClock* clock = nullptr;  // set by the caller too
  std::string_view filters;             // of the alias, set by the caller

  Condition where;
  // A condition every row passes, for the scores of optional clauses.
  Condition optional;
  // The score of a hit is BM25 where the index scores, plus score, plus the
  // SQL.
  std::string score_sql;
  // Holds for all documents with the highest possible score and no other;
  // every row = not known.
  Condition best;
  double score = 1;
  IndexScore index_score = IndexScore::None;
  bool has_min_score = false;
  Condition after;  // search_after
  // The raw "query" JSON, byte-exact; a scroll id carries it so every page
  // re-translates instead of round-tripping SQL through the client.
  std::string query_raw;
  // In order; also appended to the SELECT list so the handler can emit per-hit
  // "sort" arrays.
  std::vector<SortField> sort_fields;
  std::optional<Collapse> collapse;
  std::vector<Aggregation> aggs;
  std::optional<Nearest> nearest;
  bool searches_nearest = false;  // the body has a [knn]
  std::string relation;           // to read instead of the index
  int64_t size = 10;
  int64_t from = 0;
  // How many hits the total counts, -1 = there is no total.
  std::optional<int64_t> total_up_to;
  std::string cursor;  // the raw "search_after"
  SourceFilter source;
  std::vector<HitField> hit_fields;
  std::vector<Highlight> highlights;
  // Sorts by _doc alone, the order that is cheapest to read.
  bool any_order = false;
  std::optional<std::vector<std::string>> stored_fields;
  bool uses_match = false;
  bool explain = false;
  bool shows_id = true;

  bool Ranks() const { return index_score != IndexScore::None; }
  // Whether the score differs between the hits.
  bool Varies() const {
    return index_score >= IndexScore::Varying || !score_sql.empty();
  }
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

// Translates a JSON array of queries, for the index of the request, which also
// collects their lookups.
bool TranslateFilters(std::string_view filters_json, const FieldTypes& fields,
                      SearchRequest& request, std::vector<Filter>& out,
                      HttpResponseWriter& writer);

// Why the query can't run on an index with the mappings; empty = it can.
std::string QueryError(std::string_view query, std::string_view mappings);

// The score of a row of the relation, called t.
std::string TotalScoreSql(IndexScore index_score, std::string_view score);
std::string WholeScoreSql(const SearchRequest& request);

// The condition for a relation without the inverted index.
Condition InText(std::string_view index, const Condition& condition);

// Parses a _count body: only {"query": {...}} (or nothing) is legal; fills
// where/uses_match. On failure writes the error envelope and returns false.
bool ParseCountBody(std::string_view body, std::span<const HttpParam> query,
                    const FieldTypes& fields, SearchRequest& out,
                    HttpResponseWriter& writer);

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

// Parses the body of a _delete_by_query or _update_by_query: a query, max_docs
// and conflicts.
bool ParseByQueryBody(std::string_view body, std::span<const HttpParam> query,
                      bool query_required, const FieldTypes& fields,
                      SearchRequest& out, std::optional<int64_t>& max_docs,
                      HttpResponseWriter& writer);

// Empty = valid, else why not.
std::string ConflictsError(std::string_view conflicts);

bool ParseExplainBody(std::string_view body, std::span<const HttpParam> query,
                      const FieldTypes& fields, SearchRequest& out,
                      HttpResponseWriter& writer);

}  // namespace sdb::network::http::es
