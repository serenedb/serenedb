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
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <s2/s2latlng.h>

#include <algorithm>
#include <functional>
#include <iresearch/analysis/geo_tokenizer.hpp>
#include <iresearch/analysis/keyword_tokenizer.hpp>
#include <iresearch/analysis/ngram_tokenizer.hpp>
#include <iresearch/analysis/text_tokenizer.hpp>
#include <iresearch/analysis/tokenizer.hpp>
#include <iresearch/analysis/tokenizer_config.hpp>
#include <iresearch/analysis/wildcard_tokenizer.hpp>
#include <iresearch/duckdb.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/inet/inet_ipaddress.hpp>
#include <iresearch/optimizer/optimizer_extension.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/expression/bound_conjunction_expression.hpp>
#include <iresearch/planner/expression_iterator.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/planner/logical_operator.hpp>
#include <iresearch/planner/operator/logical_filter.hpp>
#include <iresearch/planner/operator/logical_get.hpp>
#include <iresearch/search/filters/all_filter.hpp>
#include <iresearch/search/filters/boolean_filter.hpp>
#include <iresearch/search/filters/geo_filter.hpp>
#include <iresearch/search/filters/granular_range_filter.hpp>
#include <iresearch/search/filters/levenshtein_filter.hpp>
#include <iresearch/search/filters/ngram_similarity_filter.hpp>
#include <iresearch/search/filters/phrase_filter.hpp>
#include <iresearch/search/filters/prefix_filter.hpp>
#include <iresearch/search/filters/range_filter.hpp>
#include <iresearch/search/filters/regexp_filter.hpp>
#include <iresearch/search/filters/term_filter.hpp>
#include <iresearch/search/filters/wildcard_filter.hpp>
#include <iresearch/search/filters/wildcard_ngram_filter.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/numeric_utils.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "../engine_context.h"
#include "app/embedded.h"
#include "connector/column_id.h"
#include "connector/functions/search.h"
#include "connector/functions/ts_common.hpp"
#include "connector/inet_terms.h"
#include "connector/scan/deferred_check.h"
#include "connector/scan/scan_function.h"
#include "connector/search_filter_builder.hpp"
#include "gtest/gtest.h"
#include "pg/types/logical.h"
#include "query/config.h"
#include "test_alloc.hpp"

namespace {

using namespace sdb;
using sdb::connector::ColumnGetter;
using sdb::connector::SearchColumnInfo;

// Sentinel tokenizer column id shared by analyzer-provider stubs that need
// a non-null column reference but do not care which one. Use a value
// outside `[1, kMaxRealIdValue]` (the real-column range) and outside the
// {PK, score, offsets} synthetics so it can never collide with anything
// the catalog or filter machinery might allocate.
constexpr connector::ColumnId kTestTokenizerColumnId =
  connector::ColumnId{connector::kMaxRealColumnIdValue + 4};

// ---------------------------------------------------------------------------
// Plan capture: the production MakeSearchFilter runs from an OptimizerExtension
// hook (iresearch_plan.cpp), which fires AFTER DuckDB's built-in optimizers but
// BEFORE ColumnBindingResolver converts BoundColumnRefExpression into
// BoundReferenceExpression. The test stands in for that hook: it snapshots a
// deep copy of the plan at exactly the same point, so MakeSearchFilter here
// sees the same expression shape it would in production.
// ---------------------------------------------------------------------------
thread_local duckdb::unique_ptr<duckdb::LogicalOperator> tlCapturedPlan;

void CaptureOptimizer(duckdb::OptimizerExtensionInput& input,
                      duckdb::unique_ptr<duckdb::LogicalOperator>& plan) {
  tlCapturedPlan = plan->Copy(input.context);
}

class CapturePlanOptimizer : public duckdb::OptimizerExtension {
 public:
  CapturePlanOptimizer() { optimize_function = CaptureOptimizer; }
};

// Walks to the first LogicalFilter directly (or through a chain of
// LogicalFilter/LogicalProjection) above a LogicalGet, mirroring
// iresearch_plan.cpp:499-509.
std::pair<const duckdb::LogicalFilter*, const duckdb::LogicalGet*>
FindFilterAndGet(const duckdb::LogicalOperator& op) {
  if (op.type == duckdb::LogicalOperatorType::LOGICAL_FILTER) {
    const auto* child = op.children.empty() ? nullptr : op.children[0].get();
    while (child &&
           (child->type == duckdb::LogicalOperatorType::LOGICAL_FILTER ||
            child->type == duckdb::LogicalOperatorType::LOGICAL_PROJECTION)) {
      child = child->children.empty() ? nullptr : child->children[0].get();
    }
    if (child && child->type == duckdb::LogicalOperatorType::LOGICAL_GET) {
      return {&op.Cast<duckdb::LogicalFilter>(),
              &child->Cast<duckdb::LogicalGet>()};
    }
  }
  for (const auto& c : op.children) {
    auto result = FindFilterAndGet(*c);
    if (result.first) {
      return result;
    }
  }
  return {nullptr, nullptr};
}

// ---------------------------------------------------------------------------
// ColumnSpec: the test fixture's view of a table column. `id` is the catalog
// column id carried through into the iresearch field_id; `type` is the DuckDB
// column type used both for CREATE TABLE and for the SearchColumnInfo returned
// by the ColumnGetter; `name` is the unquoted column name that the SQL query
// references.
// ---------------------------------------------------------------------------
struct ColumnSpec {
  uint64_t id;
  duckdb::LogicalType type;
  std::string name;
  // Scoped negation and IS NULL only engage on columns that can hold NULL.
  // Tests that pin those shapes opt in.
  bool nullable = false;
};

using AnalyzerProvider = std::function<catalog::ColumnTokenizer(uint64_t)>;

catalog::ColumnTokenizer IdentityAnalyzerProvider(uint64_t) {
  static auto gKeywordTokenizer = std::make_shared<catalog::Tokenizer>(
    search::Features{}, irs::analysis::TokenizerOptions{
                          .config = irs::KeywordTokenizer::Options{}});
  auto tokenizer = irs::analysis::TokenizerPool::Acquire(
    gKeywordTokenizer->Bind(sdb::test::EngineContext(),
                            duckdb::LogicalType::VARCHAR),
    sdb::test::EngineContext());
  return {.analyzer = std::move(tokenizer),
          .features = irs::IndexFeatures::None};
}

template<irs::IndexFeatures Features>
catalog::ColumnTokenizer SegmentationAnalyzerProviderBase(uint64_t) {
  static auto gKeywordTokenizer = std::make_shared<catalog::Tokenizer>(
    search::Features{}, irs::analysis::TokenizerOptions{
                          .config = irs::analysis::TextTokenizer::Options{}});
  auto tokenizer = irs::analysis::TokenizerPool::Acquire(
    gKeywordTokenizer->Bind(sdb::test::EngineContext(),
                            duckdb::LogicalType::VARCHAR),
    sdb::test::EngineContext());
  return {.analyzer = std::move(tokenizer), .features = Features};
}

catalog::ColumnTokenizer SegmentationAnalyzerProvider(uint64_t id) {
  return SegmentationAnalyzerProviderBase<irs::IndexFeatures::Pos |
                                          irs::IndexFeatures::Freq>(id);
}

[[maybe_unused]] catalog::ColumnTokenizer NGramAnalyzerProvider(uint64_t) {
  irs::analysis::NGramTokenizer::Options ngram_opts{
    .min_gram = 2,
    .max_gram = 2,
    .preserve_original = false,
    .stream_bytes_type = irs::analysis::NGramTokenizer::InputType::UTF8,
  };
  static auto gNGramTokenizer = std::make_shared<catalog::Tokenizer>(
    search::Features{},
    irs::analysis::TokenizerOptions{.config = std::move(ngram_opts)});
  auto tokenizer = irs::analysis::TokenizerPool::Acquire(
    gNGramTokenizer->Bind(sdb::test::EngineContext(),
                          duckdb::LogicalType::VARCHAR),
    sdb::test::EngineContext());
  return {.analyzer = std::move(tokenizer),
          .features = irs::IndexFeatures::Pos | irs::IndexFeatures::Freq};
}

[[maybe_unused]] catalog::ColumnTokenizer WildcardTokenizerProvider(uint64_t) {
  irs::analysis::WildcardTokenizer::Options wildcard_opts{
    .base_analyzer =
      irs::analysis::TreeChild<irs::analysis::TokenizerOptions>{
        irs::analysis::TokenizerOptions{.config =
                                          irs::KeywordTokenizer::Options{}}},
    .ngram_size = 3,
  };
  static auto gWildcardTokenizer = std::make_shared<catalog::Tokenizer>(
    search::Features{},
    irs::analysis::TokenizerOptions{.config = std::move(wildcard_opts)});
  auto tokenizer = irs::analysis::TokenizerPool::Acquire(
    gWildcardTokenizer->Bind(sdb::test::EngineContext(),
                             duckdb::LogicalType::VARCHAR),
    sdb::test::EngineContext());
  return {
    .analyzer = std::move(tokenizer),
    .features = irs::IndexFeatures::Pos | irs::IndexFeatures::Freq,
    .tokenizer_column = kTestTokenizerColumnId,
  };
}

[[maybe_unused]] catalog::ColumnTokenizer GeoJsonTokenizerProvider(uint64_t) {
  static auto gGeoTokenizer = std::make_shared<catalog::Tokenizer>(
    search::Features{},
    irs::analysis::TokenizerOptions{
      .config = irs::analysis::GeoJsonTokenizer::Options{}});
  auto tokenizer = irs::analysis::TokenizerPool::Acquire(
    gGeoTokenizer->Bind(sdb::test::EngineContext(),
                        duckdb::LogicalType::VARCHAR),
    sdb::test::EngineContext());
  return {
    .analyzer = std::move(tokenizer),
    .features = irs::IndexFeatures::None,
    .tokenizer_column = kTestTokenizerColumnId,
  };
}

// Expected-filter builders (ported from velox test suite).
// The test's ColumnGetter returns a `SearchColumnInfo` with the column id
// stored as `field_id`; every value kind lives in a slot of that field, so
// the expected `mutable_field_id()` is the catalog column id.
constexpr irs::field_id ExpectedFieldId(uint64_t column_id) {
  return static_cast<irs::field_id>(column_id);
}

using sdb::connector::BoolTarget;

// A bare node names its `Must` bucket: that is where `MakeSearchFilter`
// puts a top-level clause, and what the old `irs::BooleanFilter` meant.
BoolTarget ToTarget(irs::BooleanFilter& node) noexcept {
  return {&node, irs::Occur::Must};
}

BoolTarget ToTarget(BoolTarget target) noexcept { return target; }

template<typename Filter, typename Source>
Filter& AddChild(Source&& parent) {
  return sdb::connector::AddFilter<Filter>(ToTarget(parent));
}

template<typename Source>
BoolTarget AddConjunction(Source&& parent) {
  return sdb::connector::AddGroup(ToTarget(parent), irs::Occur::Must);
}

// The threshold a disjunction is closed with is stamped by
// `CloseShouldBuckets` once the bucket holds the clauses it counts.
template<typename Source>
BoolTarget AddDisjunction(Source&& parent) {
  return sdb::connector::AddGroup(ToTarget(parent), irs::Occur::Should);
}

template<typename Source>
BoolTarget AddNegation(Source&& parent) {
  return sdb::connector::Negate(ToTarget(parent));
}

// The two sides the old `irs::MixedBooleanFilter` had, as the two buckets
// of one node.
BoolTarget Required(BoolTarget group) noexcept {
  return {group.node, irs::Occur::Must};
}

BoolTarget Optional(BoolTarget group) noexcept {
  return {group.node, irs::Occur::Should};
}

// A term is a leaf clause of its bucket, not a sub-filter, so what stands
// in for the old `irs::ByTerm&` is a handle on the stored clause. The
// bucket is sorted on (field, term, scorer) and a boost is none of those,
// so setting one afterwards cannot move the clause.
class TermRef {
 public:
  TermRef(BoolTarget target, irs::TermClause clause) : _occur{target.occur} {
    if (target.occur == irs::Occur::MustNot) {
      clause.scorer = nullptr;
      clause.boost = irs::kNoBoost;
    }
    target.node->Add(clause, target.occur);
    auto& terms = target.node->Bucket(target.occur).terms;
    const auto it =
      std::ranges::lower_bound(terms, clause, irs::TermClauseLess{});
    SDB_ASSERT(it != terms.end());
    _clause = &*it;
  }

  const TermRef& SetBoost(irs::score_t boost) const {
    if (_occur != irs::Occur::MustNot) {
      _clause->boost = boost;
    }
    return *this;
  }

 private:
  irs::Occur _occur;
  irs::TermClause* _clause;
};

template<typename T>
irs::DictRef ExpectedDict(const T& value) {
  if constexpr (std::is_same_v<T, bool>) {
    return value ? irs::BoolLayout::kTrue : irs::BoolLayout::kFalse;
  } else if constexpr (std::is_same_v<T, std::string_view> ||
                       std::is_same_v<T, std::string>) {
    return irs::StringLayout::kStrings;
  } else {
    return irs::NumericLayout::kNumbers;
  }
}

template<typename T>
irs::bstring ExpectedTerm(const T& value) {
  irs::bstring term;
  if constexpr (std::is_same_v<T, bool>) {
    term.assign(irs::kSlotTerm);
  } else if constexpr (std::is_same_v<T, std::string_view> ||
                       std::is_same_v<T, std::string>) {
    term.assign(irs::ViewCast<irs::byte_type>(std::string_view{value}));
  } else {
    static_assert(std::is_floating_point_v<T> || std::is_integral_v<T>,
                  "Unexpected term type");
    irs::byte_type buf[irs::numeric_utils::kNumericTermMaxSize];
    term.assign(irs::numeric_utils::EncodeNumericTerm(buf, value));
  }
  return term;
}

std::string ScorerName(const irs::Scorer* scorer) {
  if (!scorer) {
    return "none";
  }
  return scorer == &irs::ForceConstScore() ? "const" : "other";
}

template<typename T>
const irs::Scorer* ExpectedScorer() noexcept {
  if constexpr (std::is_same_v<T, std::string_view> ||
                std::is_same_v<T, std::string>) {
    return nullptr;
  } else {
    return &irs::ForceConstScore();
  }
}

template<typename T, typename Filter>
TermRef AddTermFilter(Filter&& root, uint64_t column, const T& value) {
  return {ToTarget(root),
          irs::TermClause{
            .field = ExpectedFieldId(column),
            .dict = ExpectedDict(value),
            .scorer = ExpectedScorer<T>(),
            .term = irs::ViewCast<char>(irs::bytes_view{ExpectedTerm(value)})}};
}

template<typename T, typename Filter>
irs::Filter& AddRangeFilter(Filter&& root, uint64_t column,
                            const std::optional<T>& min_value,
                            bool min_inclusive,
                            const std::optional<T>& max_value,
                            bool max_inclusive) {
  if constexpr (std::is_same_v<T, std::string_view> ||
                std::is_same_v<T, std::string>) {
    auto& range = AddChild<irs::ByRange>(root);
    *range.mutable_field_id() = ExpectedFieldId(column);
    range.SetScorer(ExpectedScorer<T>());
    auto& options = range.mutable_options()->range;
    if (min_value.has_value()) {
      options.min.assign(
        irs::ViewCast<irs::byte_type>(std::string_view{*min_value}));
      options.min_type =
        min_inclusive ? irs::BoundType::Inclusive : irs::BoundType::Exclusive;
    } else {
      options.min_type = irs::BoundType::Unbounded;
    }
    if (max_value.has_value()) {
      options.max.assign(
        irs::ViewCast<irs::byte_type>(std::string_view{*max_value}));
      options.max_type =
        max_inclusive ? irs::BoundType::Inclusive : irs::BoundType::Exclusive;
    } else {
      options.max_type = irs::BoundType::Unbounded;
    }
    return range;
  } else {
    static_assert(std::is_floating_point_v<T> || std::is_integral_v<T>,
                  "Unexpected range type");
    auto& range = AddChild<irs::ByGranularRange>(root);
    *range.mutable_field_id() = ExpectedFieldId(column);
    range.SetScorer(ExpectedScorer<T>());
    auto& options = range.mutable_options()->range;
    if (min_value.has_value()) {
      irs::SetGranularNumericTerm(options.min, *min_value);
      options.min_type =
        min_inclusive ? irs::BoundType::Inclusive : irs::BoundType::Exclusive;
    } else {
      options.min_type = irs::BoundType::Unbounded;
    }
    if (max_value.has_value()) {
      irs::SetGranularNumericTerm(options.max, *max_value);
      options.max_type =
        max_inclusive ? irs::BoundType::Inclusive : irs::BoundType::Exclusive;
    } else {
      options.max_type = irs::BoundType::Unbounded;
    }
    return range;
  }
}

template<typename Filter>
TermRef AddNullFilter(Filter&& root, uint64_t column,
                      irs::DictRef nulls = irs::NumericLayout::kNulls) {
  return {ToTarget(root), irs::TermClause{.field = ExpectedFieldId(column),
                                          .dict = nulls,
                                          .scorer = &irs::ForceConstScore()}};
}

template<typename Filter>
irs::ByWildcard& AddLikeFilter(Filter&& root, uint64_t column,
                               std::string_view value) {
  auto& wc = AddChild<irs::ByWildcard>(root);
  *wc.mutable_field_id() = ExpectedFieldId(column);
  wc.mutable_options()->term.assign(irs::ViewCast<irs::byte_type>(value));
  return wc;
}

template<typename Filter>
irs::ByPrefix& AddPrefixFilter(Filter&& root, uint64_t column,
                               std::string_view value) {
  auto& pf = AddChild<irs::ByPrefix>(root);
  *pf.mutable_field_id() = ExpectedFieldId(column);
  pf.mutable_options()->term.assign(irs::ViewCast<irs::byte_type>(value));
  return pf;
}

template<typename Filter>
irs::ByRegexp& AddRegexpFilter(
  Filter&& root, uint64_t column, std::string_view pattern,
  irs::RegexpSyntax syntax = irs::RegexpSyntax::Perl) {
  auto& re = AddChild<irs::ByRegexp>(root);
  *re.mutable_field_id() = ExpectedFieldId(column);
  auto* opts = re.mutable_options();
  opts->pattern.assign(irs::ViewCast<irs::byte_type>(pattern));
  opts->syntax = syntax;
  return re;
}

template<typename Filter>
irs::ByNGramSimilarity& AddNGramSimilarityFilter(
  Filter&& root, uint64_t column, std::vector<std::string_view> ngrams,
  float threshold = 0.7f) {
  auto& ngf = AddChild<irs::ByNGramSimilarity>(root);
  *ngf.mutable_field_id() = ExpectedFieldId(column);
  ngf.mutable_options()->threshold = threshold;
  for (auto ngram : ngrams) {
    ngf.mutable_options()->ngrams.push_back(ngram);
  }
  return ngf;
}

template<typename Filter>
irs::ByEditDistance& AddEditDistanceFilter(Filter&& root, uint64_t column,
                                           std::string_view term,
                                           uint8_t max_distance,
                                           bool with_transpositions = true,
                                           size_t max_terms = 50,
                                           std::string_view prefix = "") {
  auto& ed = AddChild<irs::ByEditDistance>(root);
  *ed.mutable_field_id() = ExpectedFieldId(column);
  ed.mutable_options()->term.assign(irs::ViewCast<irs::byte_type>(term));
  ed.mutable_options()->max_distance = max_distance;
  ed.mutable_options()->with_transpositions = with_transpositions;
  ed.mutable_options()->max_terms = max_terms;
  if (!prefix.empty()) {
    ed.mutable_options()->prefix.assign(irs::ViewCast<irs::byte_type>(prefix));
  }
  return ed;
}

template<typename Filter>
irs::ByPhrase& AddPhraseFilter(Filter&& root, uint64_t column,
                               std::vector<std::string_view> values) {
  auto& wc = AddChild<irs::ByPhrase>(root);
  *wc.mutable_field_id() = ExpectedFieldId(column);
  for (auto value : values) {
    wc.mutable_options()->template push_back<irs::ByTermOptions>().term =
      irs::ViewCast<irs::byte_type>(value);
  }
  return wc;
}

template<typename Filter>
irs::ByPhrase& AddSloppyPhraseFilter(Filter&& root, uint64_t column,
                                     std::vector<std::string_view> values,
                                     irs::PosAttr::value_t slop) {
  auto& wc = AddChild<irs::ByPhrase>(root);
  *wc.mutable_field_id() = ExpectedFieldId(column);
  for (auto value : values) {
    wc.mutable_options()->template push_back<irs::ByTermOptions>().term =
      irs::ViewCast<irs::byte_type>(value);
  }
  if (slop > 0) {
    wc.mutable_options()->set_slop(slop);
  }
  return wc;
}

// Build the same S2Point that production's ParseShape produces for a
// GeoJSON Point at (lng, lat). GeoJSON coordinate order is [lng, lat], so
// the expected origin in tests is constructed via S2LatLng::FromDegrees.
S2Point GeoPointFromDegrees(double lat, double lng) {
  return S2LatLng::FromDegrees(lat, lng).Normalized().ToPoint();
}

// GeoDistanceFilterOptions::operator== compares only `origin` and `range`
// (the analyzer-derived prefix / indexer options / stored / coding fields are
// not part of the equality contract), so the expected filter only needs to
// set those two -- exactly what FromGeoInRange / FromGeoDistanceComparison
// populate from user inputs.
template<typename Filter>
irs::GeoDistanceFilter& AddGeoDistanceFilter(Filter&& root, uint64_t column,
                                             const S2Point& origin,
                                             std::optional<double> min_distance,
                                             bool min_inclusive,
                                             std::optional<double> max_distance,
                                             bool max_inclusive) {
  auto& geo = AddChild<irs::GeoDistanceFilter>(root);
  *geo.mutable_field_id() = ExpectedFieldId(column);
  auto* options = geo.mutable_options();
  options->origin = origin;
  if (min_distance.has_value()) {
    options->range.min = *min_distance;
    options->range.min_type =
      min_inclusive ? irs::BoundType::Inclusive : irs::BoundType::Exclusive;
  }
  if (max_distance.has_value()) {
    options->range.max = *max_distance;
    options->range.max_type =
      max_inclusive ? irs::BoundType::Inclusive : irs::BoundType::Exclusive;
  }
  // FromGeoDistanceComparison stamps the tokenizer column id onto the
  // filter; mirror that here so operator== matches.
  auto column_analyzer = GeoJsonTokenizerProvider(column);
  SDB_ASSERT(irs::field_limits::valid(column_analyzer.tokenizer_column));
  options->store_field_id = column_analyzer.tokenizer_column;
  return geo;
}

// GeoFilterOptions::operator== compares only `type` and `shape`; other
// analyzer-derived fields (prefix, indexer options, stored, coding on the
// base) are ignored. We construct a Point ShapeContainer to match what the
// filter builder produces from a GeoJSON Point literal -- ParseShape walks
// the same `reset(S2Point, ...)` path, and ShapeContainer::equals checks
// type + S2 contents (coding compared via IsSameLoss, where Invalid and
// any non-U32 coding compare equal).
template<typename Filter>
irs::GeoFilter& AddGeoFilter(Filter&& root, uint64_t column,
                             const S2Point& shape_point,
                             irs::GeoFilterType type) {
  auto& gf = AddChild<irs::GeoFilter>(root);
  *gf.mutable_field_id() = ExpectedFieldId(column);
  auto* options = gf.mutable_options();
  options->type = type;
  options->shape.reset(shape_point);
  // FromGeoInRange stamps the tokenizer column id onto the filter;
  // mirror that here so operator== matches.
  auto column_analyzer = GeoJsonTokenizerProvider(column);
  SDB_ASSERT(irs::field_limits::valid(column_analyzer.tokenizer_column));
  options->store_field_id = column_analyzer.tokenizer_column;
  return gf;
}

template<typename Filter>
irs::ByWildcardNGram& AddWildcardNGramFilter(Filter&& root, uint64_t column,
                                             std::string_view pattern,
                                             bool has_positions) {
  auto column_analyzer = WildcardTokenizerProvider(column);
  auto& wf = AddChild<irs::ByWildcardNGram>(root);
  *wf.mutable_field_id() = ExpectedFieldId(column);
  auto* opts = wf.mutable_options();
  *opts = irs::ByWildcardNGramOptions{
    TestAccount(), pattern,
    irs::utils::downCast<irs::analysis::WildcardTokenizer>(
      *column_analyzer.analyzer.get()),
    has_positions, false};
  SDB_ASSERT(irs::field_limits::valid(column_analyzer.tokenizer_column));
  opts->store_field_id = column_analyzer.tokenizer_column;
  return wf;
}

template<typename Filter>
irs::ByWildcardNGram& AddRegexpNGramFilter(
  Filter&& root, uint64_t column, std::string_view pattern,
  irs::RegexpSyntax syntax = irs::RegexpSyntax::Perl) {
  auto column_analyzer = WildcardTokenizerProvider(column);
  auto& rf = AddChild<irs::ByWildcardNGram>(root);
  *rf.mutable_field_id() = ExpectedFieldId(column);
  auto* opts = rf.mutable_options();
  *opts = irs::ByWildcardNGramOptions{
    TestAccount(),
    irs::ViewCast<irs::byte_type>(pattern),
    syntax,
    irs::utils::downCast<irs::analysis::WildcardTokenizer>(
      *column_analyzer.analyzer.get()),
    (column_analyzer.features & irs::IndexFeatures::Pos) ==
      irs::IndexFeatures::Pos,
    false,
  };
  SDB_ASSERT(irs::field_limits::valid(column_analyzer.tokenizer_column));
  opts->store_field_id = column_analyzer.tokenizer_column;
  return rf;
}

// The old `irs::ByTerms{field, terms, min_match}`: one node of its own
// holding the terms of a single field, required when every one of them has
// to match and counted to `min_match` otherwise.
template<typename T, typename Filter>
irs::BooleanFilter& AddTermsFilter(Filter&& root, uint64_t column,
                                   const std::vector<T>& values,
                                   size_t min_match = 1) {
  irs::containers::TrackedStrings terms{TestAccount()};
  terms.reserve(values.size());
  for (const auto& value : values) {
    terms.push_back(irs::ViewCast<char>(irs::bytes_view{ExpectedTerm(value)}));
  }
  auto& node = sdb::connector::AddTermSet(
    ToTarget(root), ExpectedFieldId(column), ExpectedDict(values.front()),
    std::move(terms), min_match);
  node.SetScorer(ExpectedScorer<T>());
  return node;
}

// A `Should` bucket is counted against a threshold, and the clauses it
// counts go in after the node exists -- so every producer of a disjunction
// stamps the threshold once the bucket is full. The expected tree is built
// the same way round, and gets its default of one here.
void CloseShouldBuckets(irs::BooleanFilter& node) {
  for (const auto occur : irs::kAllOccur) {
    for (auto& child : node.Bucket(occur).filters) {
      if (child->type() == irs::Type<irs::BooleanFilter>::id()) {
        CloseShouldBuckets(irs::utils::downCast<irs::BooleanFilter>(*child));
      }
    }
  }
  if (node.Size(irs::Occur::Should) != 0 && node.MinShouldMatch() == 0 &&
      node.Size(irs::Occur::Must) == 0) {
    node.SetMinShouldMatch(1);
  }
}

// ---------------------------------------------------------------------------
// Fixture
// ---------------------------------------------------------------------------
class SearchFilterBuilderTest : public ::testing::Test {
 public:
  static void SetUpTestSuite() {
    if (gDb) {
      return;
    }
    gDb = new duckdb::DuckDB{sdb::app::NewInstance()};
    sdb::connector::RegisterSearchFunctions(*gDb->instance);
    sdb::connector::RegisterIResearchScanFunction(*gDb->instance);
    auto& db_config = duckdb::DBConfig::GetConfig(*gDb->instance);
    // Keep filter predicates on LogicalFilter so MakeSearchFilter can see
    // them (FILTER_PUSHDOWN would move them into LogicalGet.table_filters
    // for types DuckDB understands natively). Disable the empty-result and
    // stats-propagation passes so a query against an empty test table
    // doesn't get collapsed before we see it.
    auto& opts = db_config.options.disabled_optimizers;
    opts.insert(duckdb::OptimizerType::FILTER_PUSHDOWN);
    opts.insert(duckdb::OptimizerType::STATISTICS_PROPAGATION);
    opts.insert(duckdb::OptimizerType::EMPTY_RESULT_PULLUP);
    // REORDER_FILTER permutes LogicalFilter expressions by estimated
    // selectivity. That's fine in production but would make expected filter
    // trees brittle here, so we keep the original source-order.
    opts.insert(duckdb::OptimizerType::REORDER_FILTER);
    // IN_CLAUSE would rewrite `x IN (a, b)` into `x = a OR x = b`, flipping
    // the builder to produce a disjunction group rather than one term set.
    opts.insert(duckdb::OptimizerType::IN_CLAUSE);
    // FILTER_PULLUP extracts common disjuncts from an OR and attaches them
    // as extra AND siblings ((a=10 AND b=t) OR (a=20 AND b=d) also becomes
    // a IN {10,20} AND b IN {t,d}) which would change the filter shape.
    opts.insert(duckdb::OptimizerType::FILTER_PULLUP);
    duckdb::OptimizerExtension::Register(db_config, CapturePlanOptimizer());
    duckdb::Connection conn{*gDb};
    auto result = conn.Query("CREATE DATABASE filters");
    ASSERT_FALSE(result->HasError()) << result->GetError();
  }

  SearchFilterBuilderTest() : _conn(*gDb) {}

  void SetUp() final {
    auto result = _conn.Query("USE filters");
    ASSERT_FALSE(result->HasError()) << result->GetError();
  }

  void AssertFilter(
    irs::BooleanFilter&& expected, std::string_view sql,
    const std::vector<ColumnSpec>& columns, bool must_succeed,
    const AnalyzerProvider& analyzer_provider = IdentityAnalyzerProvider,
    std::string_view expected_error = {}) {
    AssertFilter(expected, sql, columns, must_succeed, analyzer_provider,
                 expected_error);
  }

  // When `expected_error` is non-empty, MakeSearchFilter is expected to
  // throw a user-visible validation error whose message contains that
  // substring; `must_succeed` and `expected` are ignored in that case.
  void AssertFilter(
    irs::BooleanFilter& expected, std::string_view sql,
    const std::vector<ColumnSpec>& columns, bool must_succeed,
    const AnalyzerProvider& analyzer_provider = IdentityAnalyzerProvider,
    std::string_view expected_error = {}) {
    SCOPED_TRACE(testing::Message("Parsing: <") << sql << ">");

    // All tests reference a single well-known table "foo" in one shared
    // instance, so we use CREATE OR REPLACE to let them redefine the schema
    // freely.
    std::string create_sql = "CREATE OR REPLACE TABLE foo (";
    for (size_t i = 0; i < columns.size(); ++i) {
      if (i != 0) {
        create_sql += ", ";
      }
      create_sql += columns[i].name + " " + columns[i].type.ToString();
    }
    create_sql += ")";
    auto create_res = _conn.Query(create_sql);
    ASSERT_FALSE(create_res->HasError())
      << "CREATE TABLE failed: " << create_res->GetError()
      << " (SQL: " << create_sql << ")";

    tlCapturedPlan.reset();
    _conn.BeginTransaction();
    absl::Cleanup rollback = [&] { _conn.Rollback(); };
    // ExtractPlan may throw duckdb::Exception on binding errors. We want
    // those surfaced into the test result, not swallowed.
    try {
      (void)_conn.ExtractPlan(sql);
    } catch (const std::exception& e) {
      if (must_succeed) {
        FAIL() << "ExtractPlan threw: " << e.what();
      }
      return;
    }
    ASSERT_TRUE(tlCapturedPlan) << "optimizer hook did not fire";

    auto [filter_op, get_op] = FindFilterAndGet(*tlCapturedPlan);
    if (!filter_op || !get_op) {
      if (must_succeed) {
        FAIL() << "No LogicalFilter above LogicalGet in plan for: " << sql;
      }
      return;
    }

    // Resolve BoundColumnRef bindings against the LogicalGet's projection
    // vector. The test controls the schema so column indices are always
    // valid and always have a primary index -- no defensive checks needed.
    const auto& projected = get_op->GetColumnIds();
    ColumnGetter getter =
      [ti = get_op->table_index, projected, &columns,
       &analyzer_provider](const duckdb::BoundColumnRefExpression& ref)
      -> std::optional<SearchColumnInfo> {
      // Mismatched table_index would mean the query referenced a table we
      // didn't set up -- always a bug in the test itself. SDB_VERIFY (not
      // SDB_ASSERT) so `ti` is used in release builds too.
      SDB_VERIFY(ref.Binding().table_index == ti);
      const auto local = ref.Binding().column_index.GetIndexUnsafe();
      const auto phys = projected[local].GetPrimaryIndex();
      return SearchColumnInfo{
        .field_id = static_cast<irs::field_id>(columns[phys].id),
        .nullable = columns[phys].nullable,
        .layout = sdb::connector::term_dict::LayoutOf(columns[phys].type,
                                                      /*json_leaves=*/false),
        .logical_type = columns[phys].type,
        .tokenizer = analyzer_provider(columns[phys].id)};
    };

    // Per-expression claim loop, mirroring production
    // (iresearch_plan.cpp:572-584): MakeSearchFilter is invoked once per
    // LogicalFilter expression, and a predicate it declines (non-ok status)
    // is simply not claimed instead of failing the whole build. This is
    // also what lets us coexist with DuckDB optimizer rewrites (e.g. the
    // distributivity rule adding factored conjuncts to an OR) that may
    // introduce predicates the iresearch builder doesn't translate on its
    // own. When `expected_error` is set, the first throw is captured and
    // validated; remaining expressions are not processed.
    // A term clause is sorted into its bucket rather than appended, so a
    // declined expression cannot be cut back off the root. Each one builds
    // into a node of its own, which is merged clause by clause into the
    // root only once it is claimed -- what
    // `TryClaimIResearchConjunct` does, minus the wrapper node the flatten
    // rule folds away later.
    irs::BooleanFilter root{TestAccount()};
    size_t claimed = 0;
    std::string caught_message;
    for (const auto& expr : filter_op->expressions) {
      if (_mutate_filter) {
        _mutate_filter(*expr);
      }
      irs::BooleanFilter node{TestAccount()};
      std::span<const duckdb::unique_ptr<duckdb::Expression>> single{&expr, 1};
      try {
        // Pass the test connection's ClientContext through so the
        // filter builder's named-analyzer resolver runs with a real
        // context (the resolver returns nullptr for unknown names,
        // surfacing the "tokenizer not found in catalog" error).
        const bool ok = sdb::connector::MakeSearchFilter(
                          node, single, getter, *_conn.context, {}, nullptr)
                          .ok();
        const bool built = absl::c_any_of(
          irs::kAllOccur, [&](irs::Occur o) { return node.Size(o) != 0; });
        if (ok && built) {
          ++claimed;
          for (const auto occur : irs::kAllOccur) {
            auto& bucket = node.Bucket(occur);
            root.MoveTerms(bucket.terms, occur);
            for (auto& child : bucket.filters) {
              root.Add(std::move(child), occur);
            }
          }
        }
      } catch (const std::exception& e) {
        caught_message = e.what();
        break;
      }
    }
    if (!expected_error.empty()) {
      ASSERT_FALSE(caught_message.empty())
        << "expected MakeSearchFilter to throw";
      ASSERT_NE(caught_message.find(expected_error), std::string::npos)
        << "exception message: <" << caught_message << ">\n"
        << "expected substring: <" << expected_error << ">";
      return;
    }
    ASSERT_TRUE(caught_message.empty())
      << "MakeSearchFilter threw unexpectedly: " << caught_message;
    ASSERT_EQ(claimed > 0, must_succeed);
    if (must_succeed) {
      CloseShouldBuckets(expected);
      const auto dump = [](this auto& self, const irs::Filter& f,
                           std::string& out, int depth) -> void {
        out.append(depth * 2, ' ');
        const auto type = f.type();
        const auto name = [&]() -> std::string {
          if (type == irs::Type<irs::BooleanFilter>::id()) {
            const auto& node = irs::utils::downCast<irs::BooleanFilter>(f);
            return absl::StrCat("Boolean(mm=", node.MinShouldMatch(), ")");
          }
          if (type == irs::Type<irs::ByRange>::id()) {
            return absl::StrCat(
              "ByRange(f=", irs::utils::downCast<irs::ByRange>(f).field_id(),
              ")");
          }
          if (type == irs::Type<irs::ByGranularRange>::id()) {
            return absl::StrCat(
              "ByGranularRange(f=",
              irs::utils::downCast<irs::ByGranularRange>(f).field_id(), ")");
          }
          return std::string{f.type()().name()};
        }();
        out += name + "\n";
        if (type == irs::Type<irs::BooleanFilter>::id()) {
          const auto& node = irs::utils::downCast<irs::BooleanFilter>(f);
          for (const auto occur : irs::kAllOccur) {
            for (const auto& clause : node.Terms(occur)) {
              out.append((depth + 1) * 2, ' ');
              absl::StrAppend(&out, "Term(occur=", irs::OccurIndex(occur),
                              ", f=", clause.field, ", boost=", clause.boost,
                              ", scorer=", ScorerName(clause.scorer), ")\n");
            }
            for (const auto& child : node.Filters(occur)) {
              out.append((depth + 1) * 2, ' ');
              absl::StrAppend(&out, "occur=", irs::OccurIndex(occur), "\n");
              self(*child, out, depth + 2);
            }
          }
          return;
        }
        const_cast<irs::Filter&>(f).VisitChildren(
          [&](irs::Filter::ptr& child, bool) {
            if (child) {
              self(*child, out, depth + 1);
            }
          });
      };
      const auto dump_of = [&](const irs::Filter& f) {
        std::string out;
        dump(f, out, 0);
        return out;
      };
      ASSERT_EQ(root, expected) << "actual:\n"
                                << dump_of(root) << "expected:\n"
                                << dump_of(expected);
    }
  }

 protected:
  static inline duckdb::DuckDB* gDb = nullptr;
  duckdb::Connection _conn;
  std::function<void(duckdb::Expression&)> _mutate_filter;
};

// ---------------------------------------------------------------------------
// Tests (ported from velox search_filter_builder_test.cpp)
//
// DuckDB doesn't parse the PostgreSQL type aliases (bpchar, int2, int4) the
// velox test used in CAST expressions, so those become DuckDB's native
// spellings (VARCHAR, SMALLINT, INTEGER) here.
// ---------------------------------------------------------------------------

// ===========================================================================
// Type resolution
// ===========================================================================

TEST_F(SearchFilterBuilderTest, test_TypesResolving) {
  {
    std::vector<ColumnSpec> columns{
      {.id = 1, .type = duckdb::LogicalType::FLOAT, .name = "b"}};
    irs::BooleanFilter expected{TestAccount()};
    AddTermFilter<float>(expected, 1, 10);
    AssertFilter(expected, "SELECT * FROM foo WHERE b = 10", columns, true);
  }
  {
    std::vector<ColumnSpec> columns{
      {.id = 1, .type = duckdb::LogicalType::DOUBLE, .name = "b"}};
    irs::BooleanFilter expected{TestAccount()};
    AddTermFilter<double>(expected, 1, 10);
    AssertFilter(expected, "SELECT * FROM foo WHERE b = 10", columns, true);
  }
  {
    std::vector<ColumnSpec> columns{
      {.id = 1, .type = duckdb::LogicalType::TINYINT, .name = "b"}};
    irs::BooleanFilter expected{TestAccount()};
    AddTermFilter<int32_t>(expected, 1, 1);
    AssertFilter(expected, "SELECT * FROM foo WHERE b = CAST(1 AS VARCHAR)",
                 columns, true);
  }
  {
    std::vector<ColumnSpec> columns{
      {.id = 1, .type = duckdb::LogicalType::SMALLINT, .name = "b"}};
    irs::BooleanFilter expected{TestAccount()};
    AddTermFilter<int32_t>(expected, 1, 10);
    AssertFilter(expected, "SELECT * FROM foo WHERE b = CAST(10 AS SMALLINT)",
                 columns, true);
  }
  {
    std::vector<ColumnSpec> columns{
      {.id = 1, .type = duckdb::LogicalType::SMALLINT, .name = "b"}};
    irs::BooleanFilter expected{TestAccount()};
    AddRangeFilter<int32_t>(expected, 1, 10, false, std::nullopt, false);
    AssertFilter(expected, "SELECT * FROM foo WHERE b > CAST(10 AS SMALLINT)",
                 columns, true);
  }
  {
    std::vector<ColumnSpec> columns{
      {.id = 1, .type = duckdb::LogicalType::SMALLINT, .name = "b"}};
    irs::BooleanFilter expected{TestAccount()};
    AddTermsFilter<int32_t>(expected, 1, {10, 11});
    AssertFilter(expected,
                 "SELECT * FROM foo WHERE b IN (CAST(10 AS SMALLINT), "
                 "CAST(11 AS SMALLINT))",
                 columns, true);
  }
  {
    std::vector<ColumnSpec> columns{
      {.id = 1, .type = duckdb::LogicalType::BOOLEAN, .name = "b"}};
    irs::BooleanFilter expected{TestAccount()};
    AddTermFilter<bool>(expected, 1, true);
    AssertFilter(expected, "SELECT * FROM foo WHERE b = true", columns, true);
  }
  {
    // Non-keyword analyzer rejects plain a = 'foo' on a VARCHAR column.
    // Use the TSQUERY surface (`b @@ 'foo'`) for analyzed columns.
    std::vector<ColumnSpec> columns{
      {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
    irs::BooleanFilter expected{TestAccount()};
    AssertFilter(expected, "SELECT * FROM foo WHERE b = 'foo'", columns, false,
                 SegmentationAnalyzerProvider);
  }
  {
    // TSQUERY-surface equality is accepted on a segmenting analyzer:
    // `b @@ 'foo'` tokenises through the column analyzer and emits
    // ByTerm for the single resulting token.
    std::vector<ColumnSpec> columns{
      {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
    irs::BooleanFilter expected{TestAccount()};
    AddTermFilter<std::string_view>(expected, 1, std::string_view{"foo"});
    AssertFilter(expected, "SELECT * FROM foo WHERE b @@ 'foo'", columns, true,
                 SegmentationAnalyzerProvider);
  }
}

// ===========================================================================
// OR / AND / NOT
// ===========================================================================

TEST_F(SearchFilterBuilderTest, test_SimpleDisjunction) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddTermFilter<int32_t>(or_filter, 1, 10);
  AddTermFilter<int32_t>(or_filter, 1, 11);
  AssertFilter(expected, "SELECT * FROM foo WHERE b = 10 OR b = 11", columns,
               true);
}

TEST_F(SearchFilterBuilderTest, test_SimpleDisjunctionDifferentFields) {
  std::vector<ColumnSpec> columns{
    {.id = 300, .type = duckdb::LogicalType::INTEGER, .name = "a"},
    {.id = 512, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddTermFilter<int32_t>(or_filter, 300, 10);
  AddTermFilter<std::string_view>(or_filter, 512, std::string_view{"foobar"});
  AssertFilter(expected, "SELECT * FROM foo WHERE a = '10' OR b = 'foobar'",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_MultipleOr) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddTermFilter<int32_t>(or_filter, 1, 5);
  AddTermFilter<int32_t>(or_filter, 1, 10);
  AddTermFilter<int32_t>(or_filter, 1, 15);
  AssertFilter(expected, "SELECT * FROM foo WHERE a = 5 OR a = 10 OR a = 15",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_SimpleConjunction) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"},
    {.id = 2, .type = duckdb::LogicalType::INTEGER, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<int32_t>(expected, 1, 10);
  AddTermFilter<int32_t>(expected, 2, 20);
  AssertFilter(expected, "SELECT * FROM foo WHERE a = 10 AND b = 20", columns,
               true);
}

TEST_F(SearchFilterBuilderTest, test_MultipleAnd) {
  std::vector<ColumnSpec> columns{
    {.id = 1000, .type = duckdb::LogicalType::INTEGER, .name = "a"},
    {.id = 2000, .type = duckdb::LogicalType::VARCHAR, .name = "b"},
    {.id = 3000, .type = duckdb::LogicalType::BOOLEAN, .name = "c"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<int32_t>(expected, 1000, 10);
  AddTermFilter<std::string_view>(expected, 2000, std::string_view{"test"});
  AddTermFilter<bool>(expected, 3000, true);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE a = 10 AND b = 'test' AND c = true",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_NotTerm) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  auto not_filter = AddNegation(expected);
  AddTermFilter<int32_t>(not_filter, 1, 10);
  AssertFilter(expected, "SELECT * FROM foo WHERE NOT (a = '10')", columns,
               true);
}

TEST_F(SearchFilterBuilderTest, test_NotOr) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<int32_t>(AddNegation(expected), 1, 10);
  AddTermFilter<int32_t>(AddNegation(expected), 1, 20);
  AssertFilter(expected, "SELECT * FROM foo WHERE NOT (a = 10 OR a = 20)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_NotAnd) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"},
    {.id = 2, .type = duckdb::LogicalType::INTEGER, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddTermFilter<int32_t>(AddNegation(AddConjunction(or_filter)), 1, 10);
  AddTermFilter<int32_t>(AddNegation(AddConjunction(or_filter)), 2, 20);
  AssertFilter(expected, "SELECT * FROM foo WHERE NOT (a = 10 AND b = 20)",
               columns, true);
}

// ===========================================================================
// Comparison operators
// ===========================================================================

TEST_F(SearchFilterBuilderTest, test_LessThanInteger) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<int32_t>(expected, 1, std::nullopt, false, 100, false);
  AssertFilter(expected, "SELECT * FROM foo WHERE a < 100", columns, true);
}

TEST_F(SearchFilterBuilderTest, test_LessThanString) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<std::string_view>(expected, 1, std::nullopt, false,
                                   std::string_view{"xyz"}, false);
  AssertFilter(expected, "SELECT * FROM foo WHERE a < 'xyz'", columns, true);
}

TEST_F(SearchFilterBuilderTest, test_LessThanOrEqualInteger) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<int32_t>(expected, 1, std::nullopt, false, 100, true);
  AssertFilter(expected, "SELECT * FROM foo WHERE a <= 100", columns, true);
}

TEST_F(SearchFilterBuilderTest, test_LessThanOrEqualString) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<std::string_view>(expected, 1, std::nullopt, false,
                                   std::string_view{"test"}, true);
  AssertFilter(expected, "SELECT * FROM foo WHERE a <= 'test'", columns, true);
}

TEST_F(SearchFilterBuilderTest, test_LessThanOrEqualStringNotIdentity) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected, "SELECT * FROM foo WHERE a <= 'test'", columns, false,
               SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_GreaterThanInteger) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<int32_t>(expected, 1, 50, false, std::nullopt, false);
  AssertFilter(expected, "SELECT * FROM foo WHERE a > 50", columns, true);
}

TEST_F(SearchFilterBuilderTest, test_GreaterThanString) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<std::string_view>(expected, 1, std::string_view{"abc"}, false,
                                   std::nullopt, false);
  AssertFilter(expected, "SELECT * FROM foo WHERE a > 'abc'", columns, true);
}

TEST_F(SearchFilterBuilderTest, test_GreaterThanOrEqualInteger) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<int32_t>(expected, 1, 50, true, std::nullopt, false);
  AssertFilter(expected, "SELECT * FROM foo WHERE a >= 50", columns, true);
}

TEST_F(SearchFilterBuilderTest, test_GreaterThanOrEqualString) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<std::string_view>(expected, 1, std::string_view{"start"}, true,
                                   std::nullopt, false);
  AssertFilter(expected, "SELECT * FROM foo WHERE a >= 'start'", columns, true);
}

// ===========================================================================
// BETWEEN
// ===========================================================================

TEST_F(SearchFilterBuilderTest, test_BetweenInteger) {
  std::vector<ColumnSpec> columns{
    {.id = 500, .type = duckdb::LogicalType::INTEGER, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<int32_t>(expected, 500, 10, true, std::nullopt, false);
  AddRangeFilter<int32_t>(expected, 500, std::nullopt, false, 100, true);
  AssertFilter(expected, "SELECT * FROM foo WHERE a BETWEEN 10 AND 100",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_BetweenString) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<std::string_view>(expected, 1, std::string_view{"apple"}, true,
                                   std::nullopt, false);
  AddRangeFilter<std::string_view>(expected, 1, std::nullopt, false,
                                   std::string_view{"orange"}, true);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE a BETWEEN 'apple' AND 'orange'",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_NotBetween) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddRangeFilter<int32_t>(or_filter, 1, std::nullopt, false, 10, false);
  AddRangeFilter<int32_t>(or_filter, 1, 50, false, std::nullopt, false);
  AssertFilter(expected, "SELECT * FROM foo WHERE a NOT BETWEEN 10 AND 50",
               columns, true);
}

// ===========================================================================
// INET ranges
// ===========================================================================

connector::inet_terms::Inet InetOf(std::string_view text) {
  const auto ip = ipaddress_from_string(text.data(), text.size());
  const auto value = connector::inet_terms::FromAddress(
    static_cast<connector::inet_terms::Family>(ip.type), ip.address.upper,
    ip.address.lower, ip.mask);
  SDB_ASSERT(value);
  return *value;
}

connector::inet_terms::Bytes InetNetworkOf(std::string_view text) {
  const auto value = InetOf(text);
  return connector::inet_terms::Network(value, value.mask);
}

irs::TrackedBstring InetLevelTerm(std::string_view network, uint32_t level) {
  return connector::inet_terms::LevelTermOf(InetOf(network).family, level,
                                            InetNetworkOf(network));
}

irs::TrackedBstring InetExactTerm(std::string_view text) {
  return connector::inet_terms::ExactTermOf(InetOf(text));
}

irs::TrackedBstring InetFirstExactTerm(std::string_view network) {
  return connector::inet_terms::FirstExactTermOf(InetOf(network).family,
                                                 InetNetworkOf(network));
}

void AddInetRange(BoolTarget target, irs::TrackedBstring min,
                  irs::BoundType min_type, irs::TrackedBstring max,
                  irs::BoundType max_type) {
  auto& range = sdb::connector::AddFilter<irs::ByRange>(target);
  *range.mutable_field_id() = ExpectedFieldId(1);
  range.SetScorer(&irs::ForceConstScore());
  auto& bounds = range.mutable_options()->range;
  bounds.min = std::move(min);
  bounds.min_type = min_type;
  bounds.max = std::move(max);
  bounds.max_type = max_type;
}

void AddInetTerm(BoolTarget target, irs::bytes_view term) {
  sdb::connector::AddTerm(target, ExpectedFieldId(1),
                          irs::StringLayout::kStrings, term, irs::kNoBoost,
                          &irs::ForceConstScore());
}

std::vector<ColumnSpec> InetColumns() {
  return {{.id = 1, .type = sdb::pg::INET(), .name = "ip"}};
}

constexpr auto kIncl = irs::BoundType::Inclusive;
constexpr auto kExcl = irs::BoundType::Exclusive;

void AddInetFamilyPrefix(BoolTarget target,
                         connector::inet_terms::Family family) {
  auto& prefix = sdb::connector::AddFilter<irs::ByPrefix>(target);
  *prefix.mutable_field_id() = ExpectedFieldId(1);
  prefix.SetScorer(&irs::ForceConstScore());
  prefix.mutable_options()->term =
    connector::inet_terms::CoarsestLevelPrefixOf(family);
}

TEST_F(SearchFilterBuilderTest, test_InetGreaterOrEqualFromBucketStart) {
  irs::BooleanFilter expected{TestAccount()};
  auto families = AddDisjunction(expected);
  auto pieces = AddDisjunction(families);
  AddInetRange(pieces, InetLevelTerm("10.1.0.0", 2), kIncl,
               InetLevelTerm("10.255.0.0", 2), kIncl);
  AddInetRange(pieces, InetLevelTerm("11.0.0.0", 3), kIncl,
               InetLevelTerm("255.0.0.0", 3), kIncl);
  AddInetFamilyPrefix(families, connector::inet_terms::Family::V6);
  AssertFilter(expected, "SELECT * FROM foo WHERE ip >= '10.1.0.0/16'",
               InetColumns(), true);
}

TEST_F(SearchFilterBuilderTest, test_InetGreaterOrEqualExcludesBucketHead) {
  irs::BooleanFilter expected{TestAccount()};
  auto families = AddDisjunction(expected);
  auto range = AddConjunction(families);
  auto pieces = AddDisjunction(range);
  AddInetRange(pieces, InetLevelTerm("10.1.0.0", 2), kIncl,
               InetLevelTerm("10.255.0.0", 2), kIncl);
  AddInetRange(pieces, InetLevelTerm("11.0.0.0", 3), kIncl,
               InetLevelTerm("255.0.0.0", 3), kIncl);
  AddInetRange({range.node, irs::Occur::MustNot},
               InetFirstExactTerm("10.1.0.0"), kIncl, InetExactTerm("10.1.0.0"),
               kExcl);
  AddInetFamilyPrefix(families, connector::inet_terms::Family::V6);
  AssertFilter(expected, "SELECT * FROM foo WHERE ip >= '10.1.0.0'",
               InetColumns(), true);
}

TEST_F(SearchFilterBuilderTest, test_InetLessOrEqualRaggedBound) {
  irs::BooleanFilter expected{TestAccount()};
  auto families = AddDisjunction(expected);
  auto pieces = AddDisjunction(families);
  AddInetRange(pieces, InetLevelTerm("0.0.0.0", 3), kIncl,
               InetLevelTerm("9.0.0.0", 3), kIncl);
  AddInetRange(pieces, InetLevelTerm("10.0.0.0", 2), kIncl,
               InetLevelTerm("10.1.0.0", 2), kIncl);
  AddInetRange(pieces, InetLevelTerm("10.2.0.0", 1), kIncl,
               InetLevelTerm("10.2.254.0", 1), kIncl);
  AddInetRange(pieces, InetFirstExactTerm("10.2.255.0"), kIncl,
               InetExactTerm("10.2.255.254"), kIncl);
  AssertFilter(expected, "SELECT * FROM foo WHERE ip <= '10.2.255.254'",
               InetColumns(), true);
}

TEST_F(SearchFilterBuilderTest, test_Boost_InetComparison) {
  irs::BooleanFilter expected{TestAccount()};
  auto boosted = AddConjunction(expected);
  boosted.node->SetBoost(2.0f);
  auto families = AddDisjunction(boosted);
  auto pieces = AddDisjunction(families);
  AddInetRange(pieces, InetLevelTerm("0.0.0.0", 3), kIncl,
               InetLevelTerm("9.0.0.0", 3), kIncl);
  AddInetTerm(pieces, InetLevelTerm("10.0.0.0", 2));
  AddInetRange(pieces, InetFirstExactTerm("10.1.0.0"), kIncl,
               InetExactTerm("10.1.0.0"), kExcl);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE (ip < '10.1.0.0')::boost(2.0)",
               InetColumns(), true);
}

TEST_F(SearchFilterBuilderTest, test_Boost_InetContainedBy) {
  irs::BooleanFilter expected{TestAccount()};
  auto boosted = AddConjunction(expected);
  boosted.node->SetBoost(2.0f);
  auto contained = AddConjunction(boosted);
  AddInetTerm(contained, InetLevelTerm("10.0.0.0", 3));
  const auto mask7 =
    connector::inet_terms::MaskTermOf(connector::inet_terms::Family::V4, 7);
  AddInetRange({contained.node, irs::Occur::MustNot}, mask7, kIncl, mask7,
               kIncl);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE (ip <<= '10.0.0.0/8')::boost(2.0)",
               InetColumns(), true);
}

TEST_F(SearchFilterBuilderTest, test_InetLessThanSplitsIntoBuckets) {
  irs::BooleanFilter expected{TestAccount()};
  auto families = AddDisjunction(expected);
  auto pieces = AddDisjunction(families);
  AddInetRange(pieces, InetLevelTerm("0.0.0.0", 3), kIncl,
               InetLevelTerm("9.0.0.0", 3), kIncl);
  AddInetTerm(pieces, InetLevelTerm("10.0.0.0", 2));
  AddInetRange(pieces, InetFirstExactTerm("10.1.0.0"), kIncl,
               InetExactTerm("10.1.0.0"), kExcl);
  AssertFilter(expected, "SELECT * FROM foo WHERE ip < '10.1.0.0'",
               InetColumns(), true);
}

// ===========================================================================
// Combined AND/OR
// ===========================================================================

TEST_F(SearchFilterBuilderTest, test_AndWithOr) {
  std::vector<ColumnSpec> columns{
    {.id = 400, .type = duckdb::LogicalType::INTEGER, .name = "a"},
    {.id = 800, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<int32_t>(expected, 400, 10);
  auto or_filter = AddDisjunction(expected);
  AddTermFilter<std::string_view>(or_filter, 800, std::string_view{"foo"});
  AddTermFilter<std::string_view>(or_filter, 800, std::string_view{"bar"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE a = 10 AND (b = 'foo' OR b = 'bar')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_AndWithComparison) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<int32_t>(expected, 1, 10, true, std::nullopt, false);
  AddRangeFilter<int32_t>(expected, 1, std::nullopt, false, 100, true);
  AssertFilter(expected, "SELECT * FROM foo WHERE a >= 10 AND a <= 100",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_OrWithComparison) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddRangeFilter<int32_t>(or_filter, 1, std::nullopt, false, 10, false);
  AddRangeFilter<int32_t>(or_filter, 1, 100, false, std::nullopt, false);
  AssertFilter(expected, "SELECT * FROM foo WHERE a < 10 OR a > 100", columns,
               true);
}

TEST_F(SearchFilterBuilderTest, test_MixedEqualsAndComparison) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "status"},
    {.id = 2, .type = duckdb::LogicalType::INTEGER, .name = "age"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"active"});
  AddRangeFilter<int32_t>(expected, 2, 18, true, std::nullopt, false);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE status = 'active' AND age >= 18",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_ComparisonNotConst) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "status"},
    {.id = 2, .type = duckdb::LogicalType::INTEGER, .name = "age"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected, "SELECT * FROM foo WHERE status <= age", columns,
               false);
}

// ===========================================================================
// NOT combined with comparisons
// ===========================================================================

TEST_F(SearchFilterBuilderTest, test_NotWithComparison) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<int32_t>(expected, 1, std::nullopt, false, 50, true);
  AssertFilter(expected, "SELECT * FROM foo WHERE NOT (a > 50)", columns, true);
}

TEST_F(SearchFilterBuilderTest, test_NotLessThan) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<int32_t>(expected, 1, 100, true, std::nullopt, false);
  AssertFilter(expected, "SELECT * FROM foo WHERE NOT (a < 100)", columns,
               true);
}

TEST_F(SearchFilterBuilderTest, test_NotGreaterThanOrEqual) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<int32_t>(expected, 1, std::nullopt, false, 50, false);
  AssertFilter(expected, "SELECT * FROM foo WHERE NOT (a >= 50)", columns,
               true);
}

TEST_F(SearchFilterBuilderTest, test_NotLessThanOrEqual) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<int32_t>(expected, 1, 25, false, std::nullopt, false);
  AssertFilter(expected, "SELECT * FROM foo WHERE NOT (a <= 25)", columns,
               true);
}

TEST_F(SearchFilterBuilderTest, test_AndWithNotOr) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::BOOLEAN, .name = "active"},
    {.id = 2, .type = duckdb::LogicalType::INTEGER, .name = "value"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<bool>(expected, 1, true);
  AddTermFilter<int32_t>(AddNegation(expected), 2, 10);
  AddTermFilter<int32_t>(AddNegation(expected), 2, 20);
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE active = true AND NOT (value = 10 OR value = 20)",
    columns, true);
}

TEST_F(SearchFilterBuilderTest, test_OrWithNot) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"},
    {.id = 2, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddTermFilter<int32_t>(or_filter, 1, 5);
  auto not_filter = AddNegation(or_filter);
  AddTermFilter<std::string_view>(not_filter, 2, std::string_view{"test"});
  AssertFilter(expected, "SELECT * FROM foo WHERE a = 5 OR NOT (b = 'test')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_DoubleNegation) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<int32_t>(expected, 1, 10);
  AssertFilter(expected, "SELECT * FROM foo WHERE NOT (NOT (a = 10))", columns,
               true);
}

// ===========================================================================
// Complex nested
// ===========================================================================

TEST_F(SearchFilterBuilderTest, test_ComplexNested) {
  std::vector<ColumnSpec> columns{
    {.id = 1024, .type = duckdb::LogicalType::INTEGER, .name = "price"},
    {.id = 2048, .type = duckdb::LogicalType::VARCHAR, .name = "tier"},
    {.id = 4096, .type = duckdb::LogicalType::BOOLEAN, .name = "enabled"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<int32_t>(expected, 1024, 100, true, std::nullopt, false);
  auto or_filter = AddDisjunction(expected);
  AddTermFilter<std::string_view>(or_filter, 2048, std::string_view{"premium"});
  AddTermFilter<std::string_view>(or_filter, 2048, std::string_view{"gold"});
  auto not_filter = AddNegation(expected);
  AddTermFilter<bool>(not_filter, 4096, false);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE price >= 100 AND (tier = 'premium' OR "
               "tier = 'gold') AND NOT (enabled = false)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_NestedNotWithComparisons) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"},
    {.id = 2, .type = duckdb::LogicalType::INTEGER, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddRangeFilter<int32_t>(or_filter, 1, std::nullopt, false, 50, true);
  AddRangeFilter<int32_t>(or_filter, 2, 100, true, std::nullopt, false);
  AssertFilter(expected, "SELECT * FROM foo WHERE NOT (a > 50 AND b < 100)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_NestedNotWithOr) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"}};
  irs::BooleanFilter root{TestAccount()};
  AddRangeFilter<int32_t>(root, 1, 10, true, std::nullopt, false);
  AddRangeFilter<int32_t>(root, 1, std::nullopt, false, 100, true);
  AssertFilter(root, "SELECT * FROM foo WHERE NOT (a < 10 OR a > 100)", columns,
               true);
}

// ===========================================================================
// Implicit casts, multi-op
// ===========================================================================

TEST_F(SearchFilterBuilderTest, test_ImplicitCastIntegerToString) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<int32_t>(expected, 1, 42);
  AssertFilter(expected, "SELECT * FROM foo WHERE a = '42'", columns, true);
}

TEST_F(SearchFilterBuilderTest, test_ImplicitCastInComparison) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<int32_t>(expected, 1, 10, true, std::nullopt, false);
  AssertFilter(expected, "SELECT * FROM foo WHERE a >= '10'", columns, true);
}

TEST_F(SearchFilterBuilderTest, test_ImplicitCastInBetween) {
  std::vector<ColumnSpec> columns{
    {.id = 65535, .type = duckdb::LogicalType::INTEGER, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<int32_t>(expected, 65535, 5, true, std::nullopt, false);
  AddRangeFilter<int32_t>(expected, 65535, std::nullopt, false, 15, true);
  AssertFilter(expected, "SELECT * FROM foo WHERE a BETWEEN '5' AND '15'",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_MultipleComparisonsOnSameField) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<int32_t>(expected, 1, 10, false, std::nullopt, false);
  AddRangeFilter<int32_t>(expected, 1, std::nullopt, false, 100, false);
  AssertFilter(expected, "SELECT * FROM foo WHERE a > 10 AND a < 100", columns,
               true);
}

TEST_F(SearchFilterBuilderTest, test_MixedOperatorsOnSameField) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "value"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddTermFilter<int32_t>(or_filter, 1, 0);
  AddRangeFilter<int32_t>(or_filter, 1, 100, true, std::nullopt, false);
  AssertFilter(expected, "SELECT * FROM foo WHERE value = 0 OR value >= 100",
               columns, true);
}

// ===========================================================================
// IN operator
// ===========================================================================

TEST_F(SearchFilterBuilderTest, test_InOperatorIntegers) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermsFilter<int32_t>(expected, 1, {10, 20, 30, 40});
  AssertFilter(expected, "SELECT * FROM foo WHERE a IN (10, 20, 30, 40)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_InOperatorStrings) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "status"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermsFilter<std::string_view>(
    expected, 1,
    {std::string_view{"active"}, std::string_view{"pending"},
     std::string_view{"completed"}});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE status IN ('active', 'pending', 'completed')",
    columns, true);
}

TEST_F(SearchFilterBuilderTest, test_InOperatorStringsNotIdentity) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "status"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE status IN ('active', 'pending', 'completed')",
    columns, false, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_InOperatorLongStrings) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "status"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermsFilter<std::string_view>(
    expected, 1,
    {std::string_view{
       "ACTIVE LONG STRING THAT WILL NOT FIT INTO INLINE STRINGVIEW"},
     std::string_view{
       "pending super string that will not fit into inline string view"},
     std::string_view{
       "COMPLETED FULL STRING THAT WILL NOT FIT INTO INLINE STRING VIEW"}});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE status IN (UPPER('active long string that will "
    "not fit into inline stringView'), LOWER('pending super strinG that will "
    "not fit into inline string view'), UPPER('completed full string that will "
    "not fit into inline string view'))",
    columns, true);
}

TEST_F(SearchFilterBuilderTest, test_InOperatorWithImplicitCast) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "fibonacci"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermsFilter<int32_t>(expected, 1, {1, 2, 3, 5, 8, 13});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE fibonacci IN ('1', '2', '3', '5', '8', '13')",
    columns, true);
}

TEST_F(SearchFilterBuilderTest, test_InOperatorWithAnd) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "type"},
    {.id = 2, .type = duckdb::LogicalType::INTEGER, .name = "value"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermsFilter<int32_t>(expected, 1, {10, 20, 30});
  AddRangeFilter<int32_t>(expected, 2, 100, true, std::nullopt, false);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE type IN (10, 20, 30) AND value >= 100",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_InOperatorWithOr) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "category"},
    {.id = 2, .type = duckdb::LogicalType::VARCHAR, .name = "name"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddTermsFilter<int32_t>(or_filter, 1, {1, 2, 3});
  AddTermFilter<std::string_view>(or_filter, 2, std::string_view{"special"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE category IN (1, 2, 3) OR name = 'special'",
    columns, true);
}

TEST_F(SearchFilterBuilderTest, test_NotIn) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "excluded"}};
  irs::BooleanFilter expected{TestAccount()};
  auto not_filter = AddNegation(expected);
  AddTermsFilter<int32_t>(not_filter, 1, {100, 200, 300});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE excluded NOT IN (100, 200, 300)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_InWithSingleValue) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "answer"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermsFilter<int32_t>(expected, 1, {42});
  AssertFilter(expected, "SELECT * FROM foo WHERE answer IN (42)", columns,
               true);
}

TEST_F(SearchFilterBuilderTest, test_InOperatorLargeColumnId) {
  std::vector<ColumnSpec> columns{
    {.id = 8192, .type = duckdb::LogicalType::INTEGER, .name = "code"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermsFilter<int32_t>(expected, 8192, {10, 20, 30, 40, 50});
  AssertFilter(expected, "SELECT * FROM foo WHERE code IN (10, 20, 30, 40, 50)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_InNotConst) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"},
    {.id = 2, .type = duckdb::LogicalType::INTEGER, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected, "SELECT * FROM foo WHERE a IN (10, b, 30, 40)",
               columns, false);
}

TEST_F(SearchFilterBuilderTest, test_InNotConst2) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"},
    {.id = 2, .type = duckdb::LogicalType::INTEGER, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected, "SELECT * FROM foo WHERE a IN (b)", columns, false);
}

TEST_F(SearchFilterBuilderTest, test_InOperatorIntegersNulls) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermsFilter<int32_t>(expected, 1, {10, 20, 30, 40});
  AssertFilter(expected, "SELECT * FROM foo WHERE a IN (10, 20, NULL, 30, 40)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_InOperatorOnlyNulls) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AddChild<irs::Empty>(expected);
  AssertFilter(expected, "SELECT * FROM foo WHERE a IN (NULL, NULL)", columns,
               true);
}

// ===========================================================================
// IS NULL / IS NOT NULL
// ===========================================================================

TEST_F(SearchFilterBuilderTest, test_IsNull) {
  std::vector<ColumnSpec> columns{{.id = 1,
                                   .type = duckdb::LogicalType::INTEGER,
                                   .name = "optional_field",
                                   .nullable = true}};
  irs::BooleanFilter expected{TestAccount()};
  AddNullFilter(expected, 1);
  AssertFilter(expected, "SELECT * FROM foo WHERE optional_field IS NULL",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_IsNullString) {
  std::vector<ColumnSpec> columns{{.id = 1,
                                   .type = duckdb::LogicalType::VARCHAR,
                                   .name = "description",
                                   .nullable = true}};
  irs::BooleanFilter expected{TestAccount()};
  AddNullFilter(expected, 1, irs::StringLayout::kNulls);
  AssertFilter(expected, "SELECT * FROM foo WHERE description IS NULL", columns,
               true);
}

TEST_F(SearchFilterBuilderTest, test_IsNotNull) {
  std::vector<ColumnSpec> columns{{.id = 1,
                                   .type = duckdb::LogicalType::INTEGER,
                                   .name = "required_field",
                                   .nullable = true}};
  irs::BooleanFilter expected{TestAccount()};
  auto not_filter = AddNegation(expected);
  AddNullFilter(not_filter, 1);
  AssertFilter(expected, "SELECT * FROM foo WHERE required_field IS NOT NULL",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_IsNotNotNull) {
  std::vector<ColumnSpec> columns{{.id = 1,
                                   .type = duckdb::LogicalType::INTEGER,
                                   .name = "required_field",
                                   .nullable = true}};
  irs::BooleanFilter expected{TestAccount()};
  AddNullFilter(expected, 1);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE NOT(required_field IS NOT NULL)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_NotIsNull) {
  std::vector<ColumnSpec> columns{{.id = 1,
                                   .type = duckdb::LogicalType::INTEGER,
                                   .name = "required_field",
                                   .nullable = true}};
  irs::BooleanFilter expected{TestAccount()};
  auto not_filter = AddNegation(expected);
  AddNullFilter(not_filter, 1);
  AssertFilter(expected, "SELECT * FROM foo WHERE NOT(required_field IS NULL)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_IsNullWithAnd) {
  std::vector<ColumnSpec> columns{
    {.id = 1,
     .type = duckdb::LogicalType::INTEGER,
     .name = "deleted_at",
     .nullable = true},
    {.id = 2, .type = duckdb::LogicalType::VARCHAR, .name = "status"}};
  irs::BooleanFilter expected{TestAccount()};
  AddNullFilter(expected, 1);
  AddTermFilter<std::string_view>(expected, 2, std::string_view{"active"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE deleted_at IS NULL AND status = 'active'", columns,
    true);
}

TEST_F(SearchFilterBuilderTest, test_IsNullWithOr) {
  std::vector<ColumnSpec> columns{{.id = 1,
                                   .type = duckdb::LogicalType::INTEGER,
                                   .name = "count",
                                   .nullable = true}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddNullFilter(or_filter, 1);
  AddTermFilter<int32_t>(or_filter, 1, 0);
  AssertFilter(expected, "SELECT * FROM foo WHERE count IS NULL OR count = 0",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_IsNullLargeColumnId) {
  std::vector<ColumnSpec> columns{{.id = 16384,
                                   .type = duckdb::LogicalType::VARCHAR,
                                   .name = "extra_data",
                                   .nullable = true}};
  irs::BooleanFilter expected{TestAccount()};
  AddNullFilter(expected, 16384, irs::StringLayout::kNulls);
  AssertFilter(expected, "SELECT * FROM foo WHERE extra_data IS NULL", columns,
               true);
}

TEST_F(SearchFilterBuilderTest, test_IsNullOrNotInside) {
  std::vector<ColumnSpec> columns{
    {.id = 1,
     .type = duckdb::LogicalType::INTEGER,
     .name = "field1",
     .nullable = true},
    {.id = 2, .type = duckdb::LogicalType::VARCHAR, .name = "field2"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddNullFilter(or_filter, 1);
  auto not_filter = AddNegation(or_filter);
  AddTermFilter<std::string_view>(not_filter, 2, std::string_view{"invalid"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE field1 IS NULL OR NOT (field2 = 'invalid')",
    columns, true);
}

TEST_F(SearchFilterBuilderTest, test_ComplexWithInAndNull) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "category"},
    {.id = 2,
     .type = duckdb::LogicalType::INTEGER,
     .name = "priority",
     .nullable = true}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermsFilter<int32_t>(expected, 1, {1, 2, 3});
  auto or_filter = AddDisjunction(expected);
  AddNullFilter(or_filter, 2);
  AddRangeFilter<int32_t>(or_filter, 2, 100, true, std::nullopt, false);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category IN (1, 2, 3) AND (priority IS "
               "NULL OR priority >= 100)",
               columns, true);
}

// ===========================================================================
// LIKE
// ===========================================================================

TEST_F(SearchFilterBuilderTest, test_Like) {
  std::vector<ColumnSpec> columns{{.id = 1,
                                   .type = duckdb::LogicalType::VARCHAR,
                                   .name = "required_field",
                                   .nullable = true}};
  irs::BooleanFilter expected{TestAccount()};
  AddLikeFilter(expected, 1, "%foo_");
  AssertFilter(expected, "SELECT * FROM foo WHERE required_field LIKE '%foo_'",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_LikeOp) {
  std::vector<ColumnSpec> columns{{.id = 1,
                                   .type = duckdb::LogicalType::VARCHAR,
                                   .name = "required_field",
                                   .nullable = true}};
  irs::BooleanFilter expected{TestAccount()};
  AddLikeFilter(expected, 1, "%foo_");
  AssertFilter(expected, "SELECT * FROM foo WHERE required_field ~~ '%foo_'",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_LikeCustomEscape) {
  // LIKE '!%!!foo_' ESCAPE '!' -> iresearch wildcard pattern \%\!foo_
  // (Doubled escape '!!' becomes '\!' which iresearch treats as a plain
  // literal '!' -- equivalent to '!' on its own as far as matching goes.)
  std::vector<ColumnSpec> columns{{.id = 1,
                                   .type = duckdb::LogicalType::VARCHAR,
                                   .name = "required_field",
                                   .nullable = true}};
  irs::BooleanFilter expected{TestAccount()};
  AddLikeFilter(expected, 1, "\\%\\!foo_");
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE required_field LIKE '!%!!foo_' ESCAPE '!'",
    columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQLikeEscape) {
  // TSQUERY-surface analogue: ts_like('\%!foo_') passes the literal
  // pattern straight through to iresearch -- no SQL ESCAPE re-mapping
  // because the function form takes a raw wildcard pattern.
  std::vector<ColumnSpec> columns{{.id = 1,
                                   .type = duckdb::LogicalType::VARCHAR,
                                   .name = "required_field",
                                   .nullable = true}};
  irs::BooleanFilter expected{TestAccount()};
  AddLikeFilter(expected, 1, "\\%!foo_");
  AssertFilter(expected,
               "SELECT * FROM foo WHERE required_field @@ ts_like('\\%!foo_')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_NotLike) {
  std::vector<ColumnSpec> columns{{.id = 1,
                                   .type = duckdb::LogicalType::VARCHAR,
                                   .name = "required_field",
                                   .nullable = true}};
  irs::BooleanFilter expected{TestAccount()};
  auto not_or = AddNegation(expected);
  AddLikeFilter(not_or, 1, "%bar_");
  AddNullFilter(not_or, 1, irs::StringLayout::kNulls);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE NOT(required_field LIKE '%bar_')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_NotGroup_Numeric_NullScoped) {
  std::vector<ColumnSpec> columns{{.id = 1,
                                   .type = duckdb::LogicalType::INTEGER,
                                   .name = "c",
                                   .nullable = true},
                                  {.id = 2,
                                   .type = duckdb::LogicalType::INTEGER,
                                   .name = "a",
                                   .nullable = true}};
  irs::BooleanFilter expected{TestAccount()};
  auto negation = AddNegation(expected);
  AddTermFilter<int32_t>(negation, 1, 6);
  AddTermFilter<int32_t>(negation, 2, 7);
  AddNullFilter(negation, 1);
  AddNullFilter(negation, 2);
  AssertFilter(expected, "SELECT * FROM foo WHERE NOT (c = 6 OR a = 7)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_NotAndGroup_Nullable_NullScoped) {
  std::vector<ColumnSpec> columns{{.id = 1,
                                   .type = duckdb::LogicalType::INTEGER,
                                   .name = "c",
                                   .nullable = true},
                                  {.id = 2,
                                   .type = duckdb::LogicalType::INTEGER,
                                   .name = "a",
                                   .nullable = true}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  auto not_c = AddNegation(AddConjunction(or_filter));
  AddTermFilter<int32_t>(not_c, 1, 6);
  AddNullFilter(not_c, 1);
  auto not_a = AddNegation(AddConjunction(or_filter));
  AddTermFilter<int32_t>(not_a, 2, 7);
  AddNullFilter(not_a, 2);
  AssertFilter(expected, "SELECT * FROM foo WHERE NOT (c = 6 AND a = 7)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_NotTerm_NullScoped) {
  std::vector<ColumnSpec> columns{{.id = 1,
                                   .type = duckdb::LogicalType::VARCHAR,
                                   .name = "opt",
                                   .nullable = true}};
  irs::BooleanFilter expected{TestAccount()};
  auto not_or = AddNegation(expected);
  AddTermFilter<std::string_view>(not_or, 1, std::string_view{"x"});
  AddNullFilter(not_or, 1, irs::StringLayout::kNulls);
  AssertFilter(expected, "SELECT * FROM foo WHERE opt != 'x'", columns, true);
}

TEST_F(SearchFilterBuilderTest, test_NotIn_NullScoped) {
  std::vector<ColumnSpec> columns{{.id = 1,
                                   .type = duckdb::LogicalType::VARCHAR,
                                   .name = "opt",
                                   .nullable = true}};
  irs::BooleanFilter expected{TestAccount()};
  auto not_or = AddNegation(expected);
  AddTermsFilter<std::string_view>(
    not_or, 1, {std::string_view{"x"}, std::string_view{"y"}});
  AddNullFilter(not_or, 1, irs::StringLayout::kNulls);
  AssertFilter(expected, "SELECT * FROM foo WHERE opt NOT IN ('x', 'y')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_NotIn_NullElement_Empty) {
  std::vector<ColumnSpec> columns{{.id = 1,
                                   .type = duckdb::LogicalType::VARCHAR,
                                   .name = "opt",
                                   .nullable = true}};
  irs::BooleanFilter expected{TestAccount()};
  AddChild<irs::Empty>(expected);
  AssertFilter(expected, "SELECT * FROM foo WHERE opt NOT IN ('x', 'y', NULL)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_NotGroup_NullLiteral_Empty) {
  std::vector<ColumnSpec> columns{{.id = 1,
                                   .type = duckdb::LogicalType::INTEGER,
                                   .name = "c",
                                   .nullable = true},
                                  {.id = 2,
                                   .type = duckdb::LogicalType::INTEGER,
                                   .name = "a",
                                   .nullable = true}};
  irs::BooleanFilter expected{TestAccount()};
  AddChild<irs::Empty>(expected);
  AddTermFilter<int32_t>(AddNegation(expected), 2, 7);
  AddNullFilter(AddNegation(expected), 2);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE NOT (c IN (1, 2, NULL) OR a = 7)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_NotGroup_NonStrictMember_NullScoped) {
  std::vector<ColumnSpec> columns{{.id = 1,
                                   .type = duckdb::LogicalType::INTEGER,
                                   .name = "c",
                                   .nullable = true}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<int32_t>(AddNegation(expected), 1, 6);
  AddNullFilter(AddNegation(expected), 1);
  AssertFilter(expected, "SELECT * FROM foo WHERE NOT (c = 6 OR c IS NULL)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_NotGroup_IndexOnly_Nullable_NullScoped) {
  std::vector<ColumnSpec> columns{{.id = 1,
                                   .type = duckdb::LogicalType::VARCHAR,
                                   .name = "t",
                                   .nullable = true},
                                  {.id = 2,
                                   .type = duckdb::LogicalType::INTEGER,
                                   .name = "c",
                                   .nullable = true}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  auto not_t = AddNegation(AddConjunction(or_filter));
  AddTermFilter<std::string_view>(not_t, 1, std::string_view{"x"});
  AddNullFilter(not_t, 1, irs::StringLayout::kNulls);
  auto not_c = AddNegation(AddConjunction(or_filter));
  AddTermFilter<int32_t>(not_c, 2, 6);
  AddNullFilter(not_c, 2);
  AssertFilter(expected, "SELECT * FROM foo WHERE NOT (t @@ 'x' AND c = 6)",
               columns, true, IdentityAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_LikeWithFunc) {
  std::vector<ColumnSpec> columns{{.id = 1,
                                   .type = duckdb::LogicalType::VARCHAR,
                                   .name = "required_field",
                                   .nullable = true}};
  irs::BooleanFilter expected{TestAccount()};
  AddLikeFilter(expected, 1, "!!!%FOO_");
  AssertFilter(expected,
               "SELECT * FROM foo WHERE required_field LIKE UPPER('!!!%foo_')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_LikeNotConst) {
  std::vector<ColumnSpec> columns{
    {.id = 1,
     .type = duckdb::LogicalType::VARCHAR,
     .name = "required_field",
     .nullable = true},
    {.id = 2, .type = duckdb::LogicalType::VARCHAR, .name = "value_field"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected,
               "SELECT * FROM foo WHERE required_field LIKE UPPER(value_field)",
               columns, false);
}

TEST_F(SearchFilterBuilderTest, test_FieldCastError) {
  irs::BooleanFilter expected{TestAccount()};
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::SMALLINT, .name = "b"}};
  AssertFilter(expected, "SELECT * FROM foo WHERE b = 999999999999", columns,
               false);
  AssertFilter(expected, "SELECT * FROM foo WHERE b <= 999999999999", columns,
               false);
  AssertFilter(expected, "SELECT * FROM foo WHERE b IN (1.24, 3.0, 4.5)",
               columns, false);
}

TEST_F(SearchFilterBuilderTest, test_LikeWithNotIdentity) {
  std::vector<ColumnSpec> columns{{.id = 1,
                                   .type = duckdb::LogicalType::VARCHAR,
                                   .name = "required_field",
                                   .nullable = true}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected,
               "SELECT * FROM foo WHERE required_field LIKE UPPER('!!!%foo_')",
               columns, false, SegmentationAnalyzerProvider);
}

// ===========================================================================
// sdb_phrase
// ===========================================================================

TEST_F(SearchFilterBuilderTest, test_SimplePhrase) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  AddPhraseFilter(expected, 1, {"quick", "brown", "fox"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE category @@ ts_phrase('quick brown fox')", columns,
    true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SimplePhraseNoFeatures) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE category @@ ts_phrase('quick brown fox')", columns,
    false, SegmentationAnalyzerProviderBase<irs::IndexFeatures::Freq>,
    "needs the column's text in the index");
}

TEST_F(SearchFilterBuilderTest, test_SimpleAndPhrase) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  AddPhraseFilter(expected, 1, {"quick", "brown", "fox"});
  AddPhraseFilter(expected, 1, {"quick", "lazy", "fox"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE category @@ ts_phrase('quick brown fox') "
    "AND category @@ ts_phrase('quick lazy fox')",
    columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SimpleOrPhrase) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddPhraseFilter(or_filter, 1, {"quick", "brown", "fox"});
  AddPhraseFilter(or_filter, 1, {"quick", "lazy", "fox"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE category @@ ts_phrase('quick brown fox') OR "
    "category @@ ts_phrase('quick lazy fox')",
    columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_PhraseExactGap) {
  // ts_phrase(field, 'quick', 2, 'fox') -- exactly 2 words between 'quick' and
  // 'fox', e.g. "quick brown lazy fox"
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  // First term: offsets zeroed by insert() for the first element
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"quick"});
  // Second term: gap=2 words -> offs_min=offs_max=3 (2+1, no implicit +1)
  phrase.mutable_options()->push_back<irs::ByTermOptions>(3, 3).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"fox"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE category @@ ts_phrase('quick', 2, 'fox')", columns,
    true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_PhraseRangeGap) {
  // ts_phrase(field, 'quick', ARRAY[1,2], 'fox') -- 1 to 2 words between
  // 'quick' and 'fox'
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"quick"});
  // gap=[1,2] words -> offs_min=2, offs_max=3 (min+1, max+1)
  phrase.mutable_options()->push_back<irs::ByTermOptions>(2, 3).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"fox"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE category @@ ts_phrase('quick', ARRAY[1,2], 'fox')",
    columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_PhraseMultipleGaps) {
  // ts_phrase(field, 'quick', 1, 'brown', 2, 'fox') -- multiple gaps
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"quick"});
  // gap=1 -> offs=2 (1+1)
  phrase.mutable_options()->push_back<irs::ByTermOptions>(2, 2).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"brown"});
  // gap=2 -> offs=3 (2+1)
  phrase.mutable_options()->push_back<irs::ByTermOptions>(3, 3).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"fox"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ ts_phrase('quick', 1, "
               "'brown', 2, 'fox')",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_PhraseGapBetweenMultiTokenPatterns) {
  // ts_phrase(field, 'quick brown', 2, 'lazy fox') -- multi-token patterns with
  // a gap: 'quick' adj 'brown', then gap=2, then 'lazy' adj 'fox'
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"quick"});
  // 'brown' is adjacent to 'quick' (within same pattern)
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"brown"});
  // 'lazy' is the first token of the next pattern -- gap=2 -> offs=3
  phrase.mutable_options()->push_back<irs::ByTermOptions>(3, 3).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"lazy"});
  // 'fox' is adjacent to 'lazy' (within same pattern)
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"fox"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ ts_phrase('quick brown', "
               "2, 'lazy fox')",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_PhraseGapTrailingError) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE category @@ ts_phrase('quick', 2)",
               columns, false, SegmentationAnalyzerProvider,
               "ts_phrase ends with a gap");
}

TEST_F(SearchFilterBuilderTest, test_PhraseConsecutiveGapsError) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  AssertFilter(
    irs::BooleanFilter{TestAccount()},
    "SELECT * FROM foo WHERE category @@ ts_phrase('quick', 1, 2, 'fox')",
    columns, false, SegmentationAnalyzerProvider,
    "ts_phrase has consecutive gaps at argument 2");
}

TEST_F(SearchFilterBuilderTest, test_PhraseGapRangeMinExceedsMaxError) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  AssertFilter(
    irs::BooleanFilter{TestAccount()},
    "SELECT * FROM foo WHERE category @@ ts_phrase('quick', ARRAY[3,1], 'fox')",
    columns, false, SegmentationAnalyzerProvider,
    "ts_phrase interval gap must satisfy 0 <= min <= max, got [3, 1]");
}

TEST_F(SearchFilterBuilderTest, test_PhraseOpenGap) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"a"});
  phrase.mutable_options()
    ->push_back<irs::ByTermOptions>(1, irs::pos_limits::kOpenGap)
    .term = irs::ViewCast<irs::byte_type>(std::string_view{"b"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE category @@ ts_phrase('a', [0, NULL], 'b')",
    columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_PhraseOpenGapMin) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"a"});
  phrase.mutable_options()
    ->push_back<irs::ByTermOptions>(3, irs::pos_limits::kOpenGap)
    .term = irs::ViewCast<irs::byte_type>(std::string_view{"b"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE category @@ ts_phrase('a', [2, NULL], 'b')",
    columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_PhraseSeqOpenGap) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.mutable_options()->push_back<irs::ByTermOptions>(0, 0).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"a"});
  phrase.mutable_options()
    ->push_back<irs::ByTermOptions>(1, irs::pos_limits::kOpenGap)
    .term = irs::ViewCast<irs::byte_type>(std::string_view{"b"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ ('a'::TSQUERY ## [0, NULL] "
               "## 'b'::TSQUERY)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_PhraseOpenGapNullMinError) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('a', [NULL, 3], 'b')",
               columns, false, SegmentationAnalyzerProvider,
               "ts_phrase gap must be a non-null non-negative integer");
}

TEST_F(SearchFilterBuilderTest, test_PhraseGapTooLargeError) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  for (const auto* where :
       {"ts_phrase('a', 4294967296, 'b')", "ts_phrase('a', 2147483647, 'b')",
        "ts_phrase('a', [0, 2147483647], 'b')",
        "ts_phrase('a', [4294967296, NULL], 'b')",
        "ts_phrase('a', [2147483647, NULL], 'b')",
        "('a'::TSQUERY ## [4294967296, NULL] ## 'b'::TSQUERY)"}) {
    SCOPED_TRACE(where);
    AssertFilter(irs::BooleanFilter{TestAccount()},
                 absl::StrCat("SELECT * FROM foo WHERE category @@ ", where),
                 columns, false, SegmentationAnalyzerProvider, "gap too large");
  }
}

TEST_F(SearchFilterBuilderTest, test_PhraseGapAtTheLimit) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"a"});
  phrase.mutable_options()
    ->push_back<irs::ByTermOptions>(2147483647, irs::pos_limits::kOpenGap)
    .term = irs::ViewCast<irs::byte_type>(std::string_view{"b"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('a', [2147483646, NULL], 'b')",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_PhraseTooWideError) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  for (const auto* where :
       {"ts_phrase('a', 2147483646, 'b', 0, 'c')",
        "ts_phrase('a', [0, 1073741823], 'b', [0, 1073741823], 'c')"}) {
    SCOPED_TRACE(where);
    AssertFilter(irs::BooleanFilter{TestAccount()},
                 absl::StrCat("SELECT * FROM foo WHERE category @@ ", where),
                 columns, false, SegmentationAnalyzerProvider,
                 "phrase is too wide");
  }
}

TEST_F(SearchFilterBuilderTest, test_TsqueryPhraseDistanceTooLargeError) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE category @@ "
               "tsquery_phrase(ts_phrase('a'), ts_phrase('b'), 2147483648)",
               columns, false, SegmentationAnalyzerProvider,
               "tsquery_phrase distance too large");
}

TEST_F(SearchFilterBuilderTest, test_PhraseScalarNullGapMatchesNothing) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  AddChild<irs::Empty>(expected);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('a', NULL, 'b')",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_PhraseOpenGapWithSlopError) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('a', [0, NULL], 'b', slop := 2)",
               columns, false, SegmentationAnalyzerProvider,
               "incompatible with interval gaps");
}

TEST_F(SearchFilterBuilderTest, test_PhraseGap_DateTimestampRejected) {
  // DATE / TIMESTAMP cast to BIGINT in DuckDB (days / microseconds),
  // but a date literal as a phrase-gap offset is nonsense. Reject at
  // parse time.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE category @@ ts_phrase('quick', "
               "DATE '2024-01-01', 'fox')",
               columns, false, SegmentationAnalyzerProvider,
               "ts_phrase gap must be a non-null non-negative integer");
}

TEST_F(SearchFilterBuilderTest, test_PhraseGap_BroadNumericTypes) {
  // The gap parser accepts any numeric type whose value coerces to a
  // non-negative int64. This covers UBIGINT, HUGEINT, and DOUBLE/
  // DECIMAL with no fractional part.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  for (const auto* gap_expr : {
         "CAST(2 AS UBIGINT)",
         "CAST(2 AS HUGEINT)",
         "CAST(2.0 AS DOUBLE)",
         "CAST(2.0 AS DECIMAL(5,2))",
       }) {
    irs::BooleanFilter expected{TestAccount()};
    auto& phrase = AddChild<irs::ByPhrase>(expected);
    *phrase.mutable_field_id() = ExpectedFieldId(1);
    phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
      irs::ViewCast<irs::byte_type>(std::string_view{"quick"});
    phrase.mutable_options()->push_back<irs::ByTermOptions>(3, 3).term =
      irs::ViewCast<irs::byte_type>(std::string_view{"fox"});
    AssertFilter(expected,
                 "SELECT * FROM foo WHERE category @@ ts_phrase('quick', " +
                   std::string{gap_expr} + ", 'fox')",
                 columns, true, SegmentationAnalyzerProvider);
  }
}

TEST_F(SearchFilterBuilderTest, test_PhraseGapFractionalRejected) {
  // The reject half of the BroadNumericTypes contract: a numeric gap
  // with a fractional part errors instead of silently rounding.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE category @@ ts_phrase('quick', "
               "1.5, 'fox')",
               columns, false, SegmentationAnalyzerProvider,
               "ts_phrase gap must be a non-null non-negative integer");
}

// ===========================================================================
// Term equality / range / IN / LIKE -- migrated from the legacy
// TERM_LT / TERM_LIKE / TERM_IN / BOOST functions to the
// native SQL operators (= / < / <= / > / >= / IN / LIKE) on identity-
// analyzed columns and the TSQUERY surface (`@@ 'val'`,
// `@@ ts_like(...)`, `@@ ts_any([...])`) on analyzed columns.
// ===========================================================================

TEST_F(SearchFilterBuilderTest, test_TermEq_Text) {
  // `b @@ 'fOo'` on a segmenting analyzer tokenises 'fOo' to 'foo'
  // and emits one term clause (single-token tokenisation collapses into
  // a term; multi-token would emit a term set counted to one).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"foo"});
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ 'fOo'", columns, true,
               SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TermEq_Identity) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"foo"});
  AssertFilter(expected, "SELECT * FROM foo WHERE b = 'foo'", columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TermLess_Identity) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<std::string_view>(expected, 1, std::nullopt, false,
                                   std::string_view{"Foo"}, false);
  AssertFilter(expected, "SELECT * FROM foo WHERE b < 'Foo'", columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TermLess_Text) {
  // LESS / LESS_EQUAL / GREATER / GREATER_EQUAL on the TSQUERY surface
  // tokenise their VARCHAR argument via the ambient analyzer
  // (segmenting -> 'Foo' becomes 'foo') and use the resulting single
  // token as the range bound.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<std::string_view>(expected, 1, std::nullopt, false,
                                   std::string_view{"foo"}, false);
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ ts_lt('Foo')", columns,
               true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TermGreater_Text) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<std::string_view>(expected, 1, std::string_view{"foo"}, false,
                                   std::nullopt, false);
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ ts_gt('foo')", columns,
               true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TermLessEq_Text) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<std::string_view>(expected, 1, std::nullopt, false,
                                   std::string_view{"foo"}, true);
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ ts_le('foo')", columns,
               true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TermGreaterEq_Text) {
  // 'fOo' tokenises to 'foo' under segmenting; the token is used as
  // the inclusive lower bound.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<std::string_view>(expected, 1, std::string_view{"foo"}, true,
                                   std::nullopt, false);
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ ts_ge('fOo')", columns,
               true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TermGreaterEq_AndLessEq_Composed) {
  // Composing GE & LE inside @@ via TSQUERY `&&` produces an iresearch
  // And of two ByRange filters.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  auto and_group = AddConjunction(expected);
  AddRangeFilter<std::string_view>(and_group, 1, std::string_view{"apple"},
                                   true, std::nullopt, false);
  AddRangeFilter<std::string_view>(and_group, 1, std::nullopt, false,
                                   std::string_view{"orange"}, true);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE a @@ (ts_ge('apple') && "
               "ts_le('orange'))",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TermGe_AndTermLe_Range_SqlAnd) {
  // Two separate `@@` predicates AND'd at the SQL level (rather than
  // composed inside a single @@ via TSQUERY `&&`) produce two
  // ByRange filters at the top-level And.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<std::string_view>(expected, 1, std::string_view{"apple"}, true,
                                   std::nullopt, false);
  AddRangeFilter<std::string_view>(expected, 1, std::nullopt, false,
                                   std::string_view{"orange"}, true);
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE a @@ ts_ge('apple') AND a @@ ts_le('orange')",
    columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TermLess_IntegerColumn) {
  // LESS on a numeric column emits irs::ByGranularRange (same shape
  // as RANGE's numeric path).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<int32_t>(expected, 1, std::nullopt, false, 100, false);
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ ts_lt(100)", columns,
               true);
}

TEST_F(SearchFilterBuilderTest, test_TermGreaterEq_IntegerColumn) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<int32_t>(expected, 1, 50, true, std::nullopt, false);
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ ts_ge(50)", columns,
               true);
}

TEST_F(SearchFilterBuilderTest, test_TermLessEq_BooleanColumn) {
  // LESS_EQUAL on a BOOLEAN column is the union of the value slots it admits.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::BOOLEAN, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto either = AddDisjunction(expected);
  AddTermFilter<bool>(either, 1, false);
  AddTermFilter<bool>(either, 1, true);
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ ts_le(true)", columns,
               true);
}

TEST_F(SearchFilterBuilderTest, test_TermLess_BooleanColumn) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::BOOLEAN, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<bool>(expected, 1, false);
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ ts_lt(true)", columns,
               true);
  irs::BooleanFilter none{TestAccount()};
  AddChild<irs::Empty>(none);
  AssertFilter(none, "SELECT * FROM foo WHERE b @@ ts_gt(true)", columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TermLess_TypeMismatchVarcharVsInt) {
  // VARCHAR bound on an INTEGER column -> bind-time error, same shape
  // as RANGE's mismatch error.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "b"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE b @@ ts_lt('foo')", columns, false,
               IdentityAnalyzerProvider, "incompatible with column type");
}

TEST_F(SearchFilterBuilderTest, test_TermLess_NullBoundRejected) {
  // NULL bound is a bind-time error -- use ts_between(NULL, ...) for
  // unbounded semantics.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "b"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE b @@ ts_lt(NULL)", columns, false,
               IdentityAnalyzerProvider, "bound must be non-null");
}

TEST_F(SearchFilterBuilderTest, test_TermLike_Text) {
  // LIKE on the TSQUERY surface does NOT tokenise the pattern --
  // it's a raw wildcard match against indexed terms.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddLikeFilter(expected, 1, "%foO_");
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ (ts_like('%foO_'))",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TermLike_Identity) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddLikeFilter(expected, 1, "%fOo_");
  AssertFilter(expected, "SELECT * FROM foo WHERE b LIKE '%fOo_'", columns,
               true);
}

TEST_F(SearchFilterBuilderTest, test_TermLike_EscapedPatternIdentity) {
  // Escaped LIKE pattern: the leading `\%` is a literal `%` (the `%`
  // is no longer a wildcard) per DuckDB's default `\`-escape rule.
  // The iresearch wildcard pattern bytes preserve the backslash
  // escape so the indexed term must contain a literal `%` followed
  // by `!foo` followed by exactly one trailing character.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddLikeFilter(expected, 1, "\\%!foo_");
  AssertFilter(expected, "SELECT * FROM foo WHERE b LIKE '\\%!foo_'", columns,
               true);
}

TEST_F(SearchFilterBuilderTest, test_TermLike_EscapedPatternSegmentation) {
  // Same escaped pattern through the TSQUERY-surface LIKE
  // constructor on a non-keyword column. LIKE on the TSQUERY
  // surface does NOT tokenise; the pattern is matched as wildcard
  // bytes against indexed terms exactly like the identity case.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddLikeFilter(expected, 1, "\\%!foo_");
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ (ts_like('\\%!foo_'))",
               columns, true, SegmentationAnalyzerProvider);
}

// Columns indexed by WildcardTokenizer get the ngram-aware ByWildcardNGram
// filter (instead of ByWildcard), so the LIKE pattern is evaluated through
// the inverted index using the analyzer's ngram tokenization.
TEST_F(SearchFilterBuilderTest, test_TermLike_WildcardTokenizer) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddWildcardNGramFilter(expected, 1, "%foo_", true);
  AssertFilter(expected, "SELECT * FROM foo WHERE b LIKE '%foo_'", columns,
               true, WildcardTokenizerProvider);
}

// Same column kind, accessed via the TSQUERY surface -- exercises
// BuildFtsLike's WildcardTokenizer dispatch.
TEST_F(SearchFilterBuilderTest, test_TermLike_WildcardTokenizer_TSQuery) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddWildcardNGramFilter(expected, 1, "%foo_", true);
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ (ts_like('%foo_'))",
               columns, true, WildcardTokenizerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TermLike_WildcardTokenizer_NotConst) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "a"},
    {.id = 2, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected, "SELECT * FROM foo WHERE a LIKE b", columns, false,
               WildcardTokenizerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TermLike_WildcardTokenizer_WithNot) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  auto not_filter = AddNegation(expected);
  AddWildcardNGramFilter(not_filter, 1, "%foo_", true);
  AssertFilter(expected, "SELECT * FROM foo WHERE NOT(a LIKE '%foo_')", columns,
               true, WildcardTokenizerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_Regexp_WildcardTokenizer) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRegexpNGramFilter(expected, 1, "foo.*bar");
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ ts_regexp('foo.*bar')",
               columns, true, WildcardTokenizerProvider);
}

TEST_F(SearchFilterBuilderTest,
       test_TSQueryMatch_Regexp_WildcardTokenizer_Posix) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRegexpNGramFilter(expected, 1, "gr[ae]y", irs::RegexpSyntax::PosixEre);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_regexp('gr[ae]y', 'posix')",
               columns, true, WildcardTokenizerProvider);
}

TEST_F(SearchFilterBuilderTest,
       test_TSQueryMatch_Regexp_WildcardTokenizer_WithNot) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto not_filter = AddNegation(expected);
  AddRegexpNGramFilter(not_filter, 1, "foo.*");
  AssertFilter(expected,
               "SELECT * FROM foo WHERE NOT (b @@ ts_regexp('foo.*'))", columns,
               true, WildcardTokenizerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TermIn_Text) {
  // ANY_OF on a segmenting analyzer tokenises each list element; for
  // single-token elements that's just a term set with one clause per
  // tokenised input.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_group = AddDisjunction(expected);
  AddTermFilter<std::string_view>(or_group, 1, std::string_view{"foo"});
  AddTermFilter<std::string_view>(or_group, 1, std::string_view{"bar"});
  AddTermFilter<std::string_view>(or_group, 1, std::string_view{"baz"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_any(['foo', 'bar', 'baZ'])",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TermIn_Identity) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermsFilter<std::string_view>(
    expected, 1,
    {std::string_view{"foo"}, std::string_view{"bAr"},
     std::string_view{"baz"}});
  AssertFilter(expected, "SELECT * FROM foo WHERE b IN ('foo', 'bAr', 'baz')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TermEq_WithAnd) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "a"},
    {.id = 2, .type = duckdb::LogicalType::INTEGER, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"foo"});
  AddRangeFilter<int32_t>(expected, 2, 10, true, std::nullopt, false);
  AssertFilter(expected, "SELECT * FROM foo WHERE a @@ 'foo' AND b >= 10",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TermEq_WithOr) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddTermFilter<std::string_view>(or_filter, 1, std::string_view{"foo"});
  AddTermFilter<std::string_view>(or_filter, 1, std::string_view{"bar"});
  AssertFilter(expected, "SELECT * FROM foo WHERE a @@ 'foo' OR a @@ 'bar'",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TermLike_WithNot) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  auto not_filter = AddNegation(expected);
  AddLikeFilter(not_filter, 1, "%foo_");
  AssertFilter(expected, "SELECT * FROM foo WHERE NOT(a @@ (ts_like('%foo_')))",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TermIn_WithAnd) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "a"},
    {.id = 2, .type = duckdb::LogicalType::INTEGER, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_group = AddDisjunction(expected);
  AddTermFilter<std::string_view>(or_group, 1, std::string_view{"x"});
  AddTermFilter<std::string_view>(or_group, 1, std::string_view{"y"});
  AddRangeFilter<int32_t>(expected, 2, 10, true, std::nullopt, false);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE a @@ ts_any(['x', 'y']) AND b >= 10",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TermEq_NotConst) {
  // Comparing two columns has no claimable shape on either surface --
  // the predicate is left for runtime.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "a"},
    {.id = 2, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected, "SELECT * FROM foo WHERE a = b", columns, false);
}

// ===========================================================================
// NGRAM -- TSQUERY-surface n-gram similarity. The canonical basic
// case is here; bare-name and threshold variants exercise arity, the
// no-features case verifies the analyzer-feature requirement.
// ===========================================================================

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_NGramBasic) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddNGramSimilarityFilter(expected, 1, {"he", "el", "ll", "lo"});
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ ts_ngram('hello')",
               columns, true, NGramAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_NGramWithThreshold) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddNGramSimilarityFilter(expected, 1, {"he", "el", "ll", "lo"}, 0.5f);
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ ts_ngram('hello', 0.5)",
               columns, true, NGramAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_NGramNoFeatures) {
  // Default keyword analyzer doesn't have Pos+Freq features required
  // for NGRAM -- bind-time error.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ ts_ngram('hello')",
               columns, false, IdentityAnalyzerProvider, "ts_ngram");
}

// ===========================================================================
// LEVENSHTEIN -- TSQUERY-surface fuzzy matching. Edge cases that the
// canonical TSQUERY-surface block (`test_TSQueryMatch_Levenshtein`)
// doesn't already cover.
// ===========================================================================

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_LevenshteinNoTranspositions) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddEditDistanceFilter(expected, 1, "test", 2, false);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_levenshtein('test', 2, false)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_LevenshteinDistanceTooHigh) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_levenshtein('test', 5)",
               columns, false, IdentityAnalyzerProvider, "ts_levenshtein");
}

TEST_F(SearchFilterBuilderTest,
       test_TSQueryMatch_LevenshteinTranspositionDistanceTooHigh) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_levenshtein('test', 4, true)",
               columns, false, IdentityAnalyzerProvider, "ts_levenshtein");
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_LevenshteinNotNegation) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto negated = AddNegation(expected);
  AddEditDistanceFilter(negated, 1, "test", 2);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ !!ts_levenshtein('test', 2)",
               columns, true);
}

// LEVENSHTEIN with the optional `prefix` 4th argument: only the suffix
// after `prefix` participates in edit-distance matching.
TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_LevenshteinWithPrefix) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddEditDistanceFilter(expected, 1, "roximate", 1,
                        /*with_transpositions=*/true,
                        /*max_terms=*/50, /*prefix=*/"app");
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ ts_levenshtein('roximate', 1, true, 'app')",
    columns, true);
}

// 4-arg form with empty prefix should behave like the 3-arg form.
TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_LevenshteinEmptyPrefix) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddEditDistanceFilter(expected, 1, "test", 2, /*with_transpositions=*/false);
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ ts_levenshtein('test', 2, false, '')",
    columns, true);
}

// 5+ arguments must be rejected with the expected hint.
TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_LevenshteinTooManyArgs) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  // DuckDB rejects the call at bind time because there is no
  // (VARCHAR, INTEGER, BOOLEAN, VARCHAR, VARCHAR) overload.
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_levenshtein('test', 1, true, "
               "'p', 'extra')",
               columns, false, IdentityAnalyzerProvider, "ts_levenshtein");
}

// ===========================================================================
// Boost (`^`) -- migrated from the legacy `BOOST(predicate, factor)`
// function to the TSQUERY-surface `^` operator. The new surface only
// supports boost on TSQUERY values (composes inside `@@`); per-
// predicate boost on arbitrary BOOLEAN expressions is no longer
// available.
// ===========================================================================

TEST_F(SearchFilterBuilderTest, test_Boost_TermEq) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"foo"})
    .SetBoost(2.0f);
  // The `'foo'::TSQUERY` cast disambiguates `^` from the numeric
  // power overload -- without it DuckDB tries `^(VARCHAR, DOUBLE)`
  // which doesn't exist.
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ 'foo'::TSQUERY ^ 2.0",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_Boost_ValueCastFold) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"foo"})
    .SetBoost(6.0f);
  // `^` and `::boost(K)` both fold into the value's boost field and
  // compose multiplicatively; the walker reads the folded constant.
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "('foo'::TSQUERY ^ 2.0)::boost(3.0)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_Boost_ValueLegInsideOr) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto group = AddDisjunction(expected);
  AddTermFilter<std::string_view>(group, 1, std::string_view{"foo"})
    .SetBoost(1000.0f);
  AddTermFilter<std::string_view>(group, 1, std::string_view{"bar"});
  // The boosted leg folds to a TSQUERY value; the `||` stays a
  // bind-time tree via the (TSQUERY, VARCHAR) overload (the builtin
  // concat operator must not capture the mixed operand pair).
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ('foo'::TSQUERY ^ 1000.0 || "
               "'bar')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_Boost_Phrase) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  AddPhraseFilter(expected, 1, {"quick", "brown", "fox"}).SetBoost(1.5f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('quick brown fox') ^ 1.5",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_Boost_Like) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddLikeFilter(expected, 1, "foo%").SetBoost(3.0f);
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ (ts_like('foo%')) ^ 3.0",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_Boost_WildcardFilter) {
  // Boost on a TSQUERY-surface LIKE against a WildcardTokenizer column
  // dispatches to ByWildcardNGram and threads the boost through.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddWildcardNGramFilter(expected, 1, "foo%", true).SetBoost(3.0f);
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ (ts_like('foo%')) ^ 3.0",
               columns, true, WildcardTokenizerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_NGramBoost) {
  // ts_ngram(...) ^ N -- TSQUERY-surface boost on n-gram similarity.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddNGramSimilarityFilter(expected, 1, {"fo", "oo"}).SetBoost(2.5f);
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ ts_ngram('foo') ^ 2.5",
               columns, true, NGramAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_LevenshteinBoost) {
  // ts_levenshtein(...) ^ N -- TSQUERY-surface boost on Levenshtein.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddEditDistanceFilter(expected, 1, "test", 2).SetBoost(1.5f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_levenshtein('test', 2) ^ 1.5",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_Boost_TermIn) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_group = AddDisjunction(expected);
  or_group.node->SetBoost(2.0f);
  AddTermFilter<std::string_view>(or_group, 1, std::string_view{"foo"});
  AddTermFilter<std::string_view>(or_group, 1, std::string_view{"bar"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_any(['foo', 'bar']) ^ 2.0",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_Boost_RangeComparison) {
  // `^` on an LT/LE/GT/GE TSQUERY value boosts the resulting ByRange.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<std::string_view>(expected, 1, std::nullopt, false,
                                   std::string_view{"foo"}, false)
    .SetBoost(1.5f);
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ ts_lt('foo') ^ 1.5",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_Boost_AndGroup) {
  // `^` on a TSQUERY `&&` group boosts the whole conjunction.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto group = AddConjunction(expected);
  group.node->SetBoost(3.0f);
  AddTermFilter<std::string_view>(group, 1, std::string_view{"x"});
  AddTermFilter<std::string_view>(group, 1, std::string_view{"y"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ ('x'::TSQUERY && 'y'::TSQUERY) ^ 3.0",
    columns, true);
}

TEST_F(SearchFilterBuilderTest, test_Boost_OrGroup) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto group = AddDisjunction(expected);
  group.node->SetBoost(2.0f);
  AddTermFilter<std::string_view>(group, 1, std::string_view{"x"});
  AddTermFilter<std::string_view>(group, 1, std::string_view{"y"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ ('x'::TSQUERY || 'y'::TSQUERY) ^ 2.0",
    columns, true);
}

TEST_F(SearchFilterBuilderTest, test_Boost_Zero) {
  // Boost factor 0 disables scoring contribution but still claims.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"foo"})
    .SetBoost(0.0f);
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ 'foo'::TSQUERY ^ 0.0",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_Boost_Negative) {
  // Negative boost factor is rejected at bind time.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ 'foo'::TSQUERY ^ -1.0",
               columns, false, IdentityAnalyzerProvider, "boost");
}

// `::boost(K)` parameterised-type cast -- composable analogue of `^ K`.
// Uses the TSQUERY_MODIFIER alias so the cast wrapper survives in the
// bound tree (different alias from source) and the walker can read
// the factor.

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_BoostCastSimple) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"foo"})
    .SetBoost(2.0f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ 'foo'::TSQUERY::boost(2.0)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_BoostCastPhrase) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddPhraseFilter(expected, 1, {"quick", "brown", "fox"}).SetBoost(1.5f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "ts_phrase('quick brown fox')::boost(1.5)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_BoostCastAndGroup) {
  // `(a && b)::boost(K)` -- both legs get boost K via the conjunction's
  // own boost slot (mirrors `^` on a `&&` group).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto group = AddConjunction(expected);
  group.node->SetBoost(3.0f);
  AddTermFilter<std::string_view>(group, 1, std::string_view{"x"});
  AddTermFilter<std::string_view>(group, 1, std::string_view{"y"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "('x'::TSQUERY && 'y'::TSQUERY)::boost(3.0)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_BoostCastNestedWithCaret) {
  // `(expr ^ 2)::boost(3)` -- multiplicative compose: 6x.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"foo"})
    .SetBoost(6.0f);
  AssertFilter(
    expected, "SELECT * FROM foo WHERE b @@ ('foo'::TSQUERY ^ 2.0)::boost(3.0)",
    columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_BoostCastCaretOnTop) {
  // `expr::boost(2) ^ 3` -- symmetric, also 6x.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"foo"})
    .SetBoost(6.0f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ 'foo'::TSQUERY::boost(2.0) ^ 3.0",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_BoostCastTokenizeThenBoost) {
  // ts_phrase(...)::tokenize('keyword')::boost(42) -- inner tokenize
  // forces raw-bytes phrase parts; outer boost multiplies.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.SetBoost(42.0f);
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"quick fox"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "ts_phrase('quick fox')::tokenize('keyword')::boost(42.0)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_BoostCastBoostThenTokenize) {
  // ts_phrase(...)::boost(42)::tokenize('keyword') -- symmetric ordering;
  // both effects must apply (tokenize override + boost 42).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.SetBoost(42.0f);
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"quick fox"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "ts_phrase('quick fox')::boost(42.0)::tokenize('keyword')",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_BoostCastZero) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"foo"})
    .SetBoost(0.0f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ 'foo'::TSQUERY::boost(0.0)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_BoostCastNegative) {
  // Negative boost factor is rejected at bind time (mirrors `^ -K`).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ 'foo'::TSQUERY::boost(-1.0)",
               columns, false);
}

// Boost on geo predicates: the legacy `BOOST(predicate, factor)` function was
// removed in favour of the TSQUERY-surface `^` operator (TSQUERY-only) and the
// `(predicate)::boost(K)` cast (BOOLEAN-predicate-friendly via
// TryDispatchSqlBoostCast). Geo functions return BOOLEAN, so the cast form
// applies. The filter builder peels the TSQUERY_MODIFIER->BOOLEAN coercion
// DuckDB inserts at the WHERE root, reads the boost factor from the cast's
// modifier, and dispatches the inner expression with `ctx.boost = K`.

TEST_F(SearchFilterBuilderTest, test_Boost_GeoInRange) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "g"}};
  irs::BooleanFilter expected{TestAccount()};
  AddGeoDistanceFilter(expected, 1, GeoPointFromDegrees(20, 10), 100.0, true,
                       500.0, true)
    .SetBoost(2.5f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE (ST_Distance_Between(g, "
               "'{\"type\":\"Point\",\"coordinates\":[10,20]}', 100.0, 500.0))"
               "::boost(2.5)",
               columns, true, GeoJsonTokenizerProvider);
}

TEST_F(SearchFilterBuilderTest, test_Boost_GeoDistance) {
  // ST_Distance_Centroid returns DOUBLE so the cast wraps the comparison
  // expression rather than the function call itself; the filter builder
  // rewrites `ST_Distance_Centroid(...) < d` into a one-sided
  // GeoDistanceFilter range and applies the boost from the surrounding
  // ::boost(K).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "g"}};
  irs::BooleanFilter expected{TestAccount()};
  AddGeoDistanceFilter(expected, 1, GeoPointFromDegrees(20, 10), std::nullopt,
                       false, 100.0, false)
    .SetBoost(1.5f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE (ST_Distance_Centroid(g,"
               "'{\"type\":\"Point\",\"coordinates\":[10,20]}') < 100.0)"
               "::boost(1.5)",
               columns, true, GeoJsonTokenizerProvider);
}

TEST_F(SearchFilterBuilderTest, test_Boost_GeoIntersects) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "g"}};
  irs::BooleanFilter expected{TestAccount()};
  AddGeoFilter(expected, 1, GeoPointFromDegrees(20, 10),
               irs::GeoFilterType::Intersects)
    .SetBoost(2.0f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE (ST_Intersects(g, "
               "'{\"type\":\"Point\",\"coordinates\":[10,20]}'))::boost(2.0)",
               columns, true, GeoJsonTokenizerProvider);
}

TEST_F(SearchFilterBuilderTest, test_Boost_GeoContains) {
  // ST_Contains(field, shape) -> IsContained (filter shape is contained
  // within indexed data).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "g"}};
  irs::BooleanFilter expected{TestAccount()};
  AddGeoFilter(expected, 1, GeoPointFromDegrees(20, 10),
               irs::GeoFilterType::IsContained)
    .SetBoost(3.0f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE (ST_Contains(g, "
               "'{\"type\":\"Point\",\"coordinates\":[10,20]}'))::boost(3.0)",
               columns, true, GeoJsonTokenizerProvider);
}

TEST_F(SearchFilterBuilderTest, test_Boost_GeoContains_SwappedArgs) {
  // ST_Contains(shape, field) -> Contains (filter shape contains indexed
  // data); the boost should still propagate.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "g"}};
  irs::BooleanFilter expected{TestAccount()};
  AddGeoFilter(expected, 1, GeoPointFromDegrees(20, 10),
               irs::GeoFilterType::Contains)
    .SetBoost(0.75f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE (ST_Contains("
               "'{\"type\":\"Point\",\"coordinates\":[10,20]}', g))"
               "::boost(0.75)",
               columns, true, GeoJsonTokenizerProvider);
}

// ===========================================================================
// ST_Distance_Between
//
// All tests use the canonical (lat=20, lng=10) Point centroid -- expressed in
// SQL as the GeoJSON literal '{"type":"Point","coordinates":[10,20]}' (GeoJSON
// orders coordinates [lng, lat]) and reconstructed in the expected filter via
// S2LatLng::FromDegrees(20, 10).
// ===========================================================================

TEST_F(SearchFilterBuilderTest, test_GeoInRange_Basic) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "g"}};
  irs::BooleanFilter expected{TestAccount()};
  AddGeoDistanceFilter(expected, 1, GeoPointFromDegrees(20, 10), 100.0, true,
                       500.0, true);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE ST_Distance_Between(g, "
               "'{\"type\":\"Point\",\"coordinates\":[10,20]}', 100.0, 500.0)",
               columns, true, GeoJsonTokenizerProvider);
}

TEST_F(SearchFilterBuilderTest, test_GeoInRange_GeometryField) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::GEOMETRY(), .name = "g"}};
  irs::BooleanFilter expected{TestAccount()};
  AddGeoDistanceFilter(expected, 1, GeoPointFromDegrees(20, 10), 100.0, true,
                       500.0, true);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE ST_Distance_Between(g, "
               "'{\"type\":\"Point\",\"coordinates\":[10,20]}', 100.0, 500.0)",
               columns, true, GeoJsonTokenizerProvider);
}

TEST_F(SearchFilterBuilderTest, test_GeoInRange_MinZeroLeavesUnbounded) {
  // FromGeoInRange treats min_distance == 0.0 as the absent lower bound: it
  // skips assigning range.min so the bound stays Unbounded (and `min` stays
  // at its default 0.0).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "g"}};
  irs::BooleanFilter expected{TestAccount()};
  AddGeoDistanceFilter(expected, 1, GeoPointFromDegrees(20, 10), std::nullopt,
                       false, 500.0, true);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE ST_Distance_Between(g, "
               "'{\"type\":\"Point\",\"coordinates\":[10,20]}', 0.0, 500.0)",
               columns, true, GeoJsonTokenizerProvider);
}

TEST_F(SearchFilterBuilderTest, test_GeoInRange_ExclusiveBounds) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "g"}};
  irs::BooleanFilter expected{TestAccount()};
  AddGeoDistanceFilter(expected, 1, GeoPointFromDegrees(20, 10), 100.0, false,
                       500.0, false);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE ST_Distance_Between(g, "
               "'{\"type\":\"Point\",\"coordinates\":[10,20]}', 100.0, 500.0, "
               "false, false)",
               columns, true, GeoJsonTokenizerProvider);
}

TEST_F(SearchFilterBuilderTest, test_GeoInRange_FiveArgsExclusiveMin) {
  // 5-arg form: only include_min explicit; include_max defaults to true.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "g"}};
  irs::BooleanFilter expected{TestAccount()};
  AddGeoDistanceFilter(expected, 1, GeoPointFromDegrees(20, 10), 100.0, false,
                       500.0, true);
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE ST_Distance_Between(g, "
    "'{\"type\":\"Point\",\"coordinates\":[10,20]}', 100.0, 500.0, false)",
    columns, true, GeoJsonTokenizerProvider);
}

TEST_F(SearchFilterBuilderTest, test_GeoInRange_NotNegation) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "g"}};
  irs::BooleanFilter expected{TestAccount()};
  auto negated = AddNegation(expected);
  AddGeoDistanceFilter(negated, 1, GeoPointFromDegrees(20, 10), 100.0, true,
                       500.0, true);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE NOT ST_Distance_Between(g, "
               "'{\"type\":\"Point\",\"coordinates\":[10,20]}', 100.0, 500.0)",
               columns, true, GeoJsonTokenizerProvider);
}

TEST_F(SearchFilterBuilderTest, test_GeoInRange_NonConstantCentroid) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "g"},
    {.id = 2, .type = duckdb::LogicalType::VARCHAR, .name = "c"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(
    expected, "SELECT * FROM foo WHERE ST_Distance_Between(g, c, 100.0, 500.0)",
    columns, false, GeoJsonTokenizerProvider,
    "ST_Distance_Between centroid must be a constant");
}

TEST_F(SearchFilterBuilderTest, test_GeoInRange_WrongAnalyzer) {
  // Field exists but its analyzer is not a geo analyzer -- SetupGeoFilter
  // rejects it.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "g"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected,
               "SELECT * FROM foo WHERE ST_Distance_Between(g, "
               "'{\"type\":\"Point\",\"coordinates\":[10,20]}', 100.0, 500.0)",
               columns, false, SegmentationAnalyzerProvider,
               "Tokenizer for field is not a geo analyzer");
}

TEST_F(SearchFilterBuilderTest, test_GeoInRange_InvalidGeoJsonCentroid) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "g"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected,
               "SELECT * FROM foo WHERE ST_Distance_Between(g, "
               "'not a geojson', 100.0, 500.0)",
               columns, false, GeoJsonTokenizerProvider,
               "Geo argument is not valid JSON");
}

// ===========================================================================
// ST_Distance_Centroid (rewritten by FromBinaryEq / FromComparison into
// GeoDistanceFilter range bounds when used as
// `ST_Distance_Centroid(...) OP <const>`)
// ===========================================================================

TEST_F(SearchFilterBuilderTest, test_GeoDistance_Eq) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "g"}};
  irs::BooleanFilter expected{TestAccount()};
  AddGeoDistanceFilter(expected, 1, GeoPointFromDegrees(20, 10), 100.0, true,
                       100.0, true);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE ST_Distance_Centroid(g,"
               "'{\"type\":\"Point\",\"coordinates\":[10,20]}') = 100.0",
               columns, true, GeoJsonTokenizerProvider);
}

TEST_F(SearchFilterBuilderTest, test_GeoDistance_NotEq) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "g"}};
  irs::BooleanFilter expected{TestAccount()};
  auto negated = AddNegation(expected);
  AddGeoDistanceFilter(negated, 1, GeoPointFromDegrees(20, 10), 100.0, true,
                       100.0, true);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE ST_Distance_Centroid(g,"
               "'{\"type\":\"Point\",\"coordinates\":[10,20]}') != 100.0",
               columns, true, GeoJsonTokenizerProvider);
}

TEST_F(SearchFilterBuilderTest, test_GeoDistance_Lt) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "g"}};
  irs::BooleanFilter expected{TestAccount()};
  AddGeoDistanceFilter(expected, 1, GeoPointFromDegrees(20, 10), std::nullopt,
                       false, 100.0, false);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE ST_Distance_Centroid(g,"
               "'{\"type\":\"Point\",\"coordinates\":[10,20]}') < 100.0",
               columns, true, GeoJsonTokenizerProvider);
}

TEST_F(SearchFilterBuilderTest, test_GeoDistance_Le) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "g"}};
  irs::BooleanFilter expected{TestAccount()};
  AddGeoDistanceFilter(expected, 1, GeoPointFromDegrees(20, 10), std::nullopt,
                       false, 100.0, true);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE ST_Distance_Centroid(g,"
               "'{\"type\":\"Point\",\"coordinates\":[10,20]}') <= 100.0",
               columns, true, GeoJsonTokenizerProvider);
}

TEST_F(SearchFilterBuilderTest, test_GeoDistance_Gt) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "g"}};
  irs::BooleanFilter expected{TestAccount()};
  AddGeoDistanceFilter(expected, 1, GeoPointFromDegrees(20, 10), 100.0, false,
                       std::nullopt, false);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE ST_Distance_Centroid(g,"
               "'{\"type\":\"Point\",\"coordinates\":[10,20]}') > 100.0",
               columns, true, GeoJsonTokenizerProvider);
}

TEST_F(SearchFilterBuilderTest, test_GeoDistance_Ge) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "g"}};
  irs::BooleanFilter expected{TestAccount()};
  AddGeoDistanceFilter(expected, 1, GeoPointFromDegrees(20, 10), 100.0, true,
                       std::nullopt, false);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE ST_Distance_Centroid(g,"
               "'{\"type\":\"Point\",\"coordinates\":[10,20]}') >= 100.0",
               columns, true, GeoJsonTokenizerProvider);
}

TEST_F(SearchFilterBuilderTest, test_GeoDistance_GeometryField) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::GEOMETRY(), .name = "g"}};
  irs::BooleanFilter expected{TestAccount()};
  AddGeoDistanceFilter(expected, 1, GeoPointFromDegrees(20, 10), std::nullopt,
                       false, 500.0, false);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE ST_Distance_Centroid(g,"
               "'{\"type\":\"Point\",\"coordinates\":[10,20]}') < 500.0",
               columns, true, GeoJsonTokenizerProvider);
}

TEST_F(SearchFilterBuilderTest, test_GeoDistance_NonConstantDistance) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "g"},
    {.id = 2, .type = duckdb::LogicalType::DOUBLE, .name = "d"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected,
               "SELECT * FROM foo WHERE ST_Distance_Centroid(g,"
               "'{\"type\":\"Point\",\"coordinates\":[10,20]}') < d",
               columns, false, GeoJsonTokenizerProvider,
               "Geo distance: comparison value must be a constant DOUBLE");
}

TEST_F(SearchFilterBuilderTest, test_GeoDistance_WrongAnalyzer) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "g"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected,
               "SELECT * FROM foo WHERE ST_Distance_Centroid(g,"
               "'{\"type\":\"Point\",\"coordinates\":[10,20]}') < 100.0",
               columns, false, SegmentationAnalyzerProvider,
               "Tokenizer for field is not a geo analyzer");
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_BoostCastLevenshtein) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddEditDistanceFilter(expected, 1, "test", 2).SetBoost(2.5f);
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ ts_levenshtein('test', 2)::boost(2.5)",
    columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_BoostCastNGram) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddNGramSimilarityFilter(expected, 1, {"fo", "oo"}).SetBoost(2.5f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_ngram('foo')::boost(2.5)",
               columns, true, NGramAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_BoostCastLike) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddLikeFilter(expected, 1, "foo%").SetBoost(3.0f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ (ts_like('foo%'))::boost(3.0)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_BoostCastRange) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<std::string_view>(expected, 1, std::nullopt, false,
                                   std::string_view{"foo"}, false)
    .SetBoost(1.5f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_lt('foo')::boost(1.5)", columns,
               true);
}

// `(predicate)::boost(K)` -- boost a SQL predicate outside `@@`.
// The cast peels through both the WHERE-coercion (BOOSTED -> BOOLEAN)
// and the user-written boost cast (BOOLEAN -> BOOSTED), then
// recurses into the SQL-surface dispatch with WithBoost(K).

TEST_F(SearchFilterBuilderTest, test_Boost_SqlComparison) {
  // (b > 50)::boost(2.0) -- numeric range gets boost 2.0.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<int32_t>(expected, 1, 50, false, std::nullopt, false)
    .SetBoost(2.0f);
  AssertFilter(expected, "SELECT * FROM foo WHERE (b > 50)::boost(2.0)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_Boost_SqlEquality) {
  // (b = 'foo')::boost(0.5) -- term filter gets boost 0.5.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"foo"})
    .SetBoost(0.5f);
  AssertFilter(expected, "SELECT * FROM foo WHERE (b = 'foo')::boost(0.5)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_Boost_SqlBetween) {
  // (b BETWEEN 1 AND 10)::boost(2.0) -- BETWEEN's And group gets boost 2.0.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto group = AddConjunction(expected);
  group.node->SetBoost(2.0f);
  AddRangeFilter<int32_t>(group, 1, 1, true, std::nullopt, false);
  AddRangeFilter<int32_t>(group, 1, std::nullopt, false, 10, true);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE (b BETWEEN 1 AND 10)::boost(2.0)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_Boost_SqlIn) {
  // (a IN ('x','y'))::boost(2.0) -- the term-set node gets boost 2.0.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "a"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermsFilter<std::string_view>(
    expected, 1, {std::string_view{"x"}, std::string_view{"y"}})
    .SetBoost(2.0f);
  AssertFilter(expected, "SELECT * FROM foo WHERE (a IN ('x','y'))::boost(2.0)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_Boost_SqlLike) {
  // (col LIKE '%foo_')::boost(2.0) -- the underlying `~~` operator
  // path; the wildcard pattern is preserved as-is.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "col"}};
  irs::BooleanFilter expected{TestAccount()};
  AddLikeFilter(expected, 1, "%foo_").SetBoost(2.0f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE (col LIKE '%foo_')::boost(2.0)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_Boost_SqlLikePrefix) {
  // (col LIKE 'pre%')::boost(2.0) -- DuckDB rewrites this to
  // `prefix(col, 'pre')`. On keyword-analyzed columns we emit the
  // dedicated irs::ByPrefix filter (cheaper than a wildcard pattern
  // scan).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "col"}};
  irs::BooleanFilter expected{TestAccount()};
  AddPrefixFilter(expected, 1, std::string_view{"pre"}).SetBoost(2.0f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE (col LIKE 'pre%')::boost(2.0)", columns,
               true);
}

TEST_F(SearchFilterBuilderTest, test_SqlPrefixUnboosted) {
  // Bare `col LIKE 'pre%'` (no boost) -- claim the rewritten
  // `prefix(col, 'pre')` and emit irs::ByPrefix directly.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "col"}};
  irs::BooleanFilter expected{TestAccount()};
  AddPrefixFilter(expected, 1, std::string_view{"pre"});
  AssertFilter(expected, "SELECT * FROM foo WHERE col LIKE 'pre%'", columns,
               true);
}

TEST_F(SearchFilterBuilderTest, test_Boost_SqlEqualityInOr) {
  // Boosted equality inside an OR group -- verifies that the boost
  // peel propagates the factor through the disjunction group's child
  // dispatch and onto the per-leg term clause.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "sku"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_group = AddDisjunction(expected);
  AddTermFilter<std::string_view>(or_group, 1, std::string_view{"alpha-1"});
  AddTermFilter<std::string_view>(or_group, 1, std::string_view{"beta-1"})
    .SetBoost(1000.0f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE sku = 'alpha-1' OR (sku = "
               "'beta-1')::boost(1000.0)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_Boost_SqlPrefixInOr) {
  // Boosted LIKE 'pre%' (rewritten by DuckDB to prefix(...)) inside
  // an OR group -- verifies boost propagates onto the ByPrefix leg.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "sku"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_group = AddDisjunction(expected);
  AddPrefixFilter(or_group, 1, std::string_view{"alpha-"});
  AddPrefixFilter(or_group, 1, std::string_view{"beta-"}).SetBoost(1000.0f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE sku LIKE 'alpha-%' OR (sku LIKE "
               "'beta-%')::boost(1000.0)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_Boost_SqlAndCombined) {
  // Mix TSQUERY-surface boost with SQL-surface boost in one query.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "a"},
    {.id = 2, .type = duckdb::LogicalType::INTEGER, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"q"});
  AddRangeFilter<int32_t>(expected, 2, 50, false, std::nullopt, false)
    .SetBoost(2.0f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE a @@ 'q' AND (b > 50)::boost(2.0)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_Boost_SqlNegated) {
  // NOT (b > 50)::boost(2.0) -- boost survives negation. DuckDB's
  // expression simplifier folds NOT (b > 50) -> b <= 50 before the
  // optimizer extension runs, so we observe the rewritten range
  // (with boost still applied).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<int32_t>(expected, 1, std::nullopt, false, 50, true)
    .SetBoost(2.0f);
  AssertFilter(expected, "SELECT * FROM foo WHERE NOT (b > 50)::boost(2.0)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_Boost_SqlUnclaimable_BindError) {
  // (unindexed_col > 50)::boost(2.0) -- unindexed column; the boost
  // peel can't claim and escalates to a specific error.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "indexed_col"}};
  AssertFilter(
    irs::BooleanFilter{TestAccount()},
    "SELECT * FROM foo WHERE (unindexed_col > 50)::boost(2.0)", columns, false,
    IdentityAnalyzerProvider,
    "::boost(K) used on a predicate the inverted index could not claim");
}

TEST_F(SearchFilterBuilderTest, test_Boost_SqlUnclaimable_NonConstRhs) {
  // (b > c)::boost(2.0) -- non-constant RHS isn't claimable; same
  // bind-time error as the unindexed-column case.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "b"},
    {.id = 2, .type = duckdb::LogicalType::INTEGER, .name = "c"}};
  AssertFilter(
    irs::BooleanFilter{TestAccount()},
    "SELECT * FROM foo WHERE (b > c)::boost(2.0)", columns, false,
    IdentityAnalyzerProvider,
    "::boost(K) used on a predicate the inverted index could not claim");
}

// Trivial BOOLEAN constants short-circuit at any TSQUERY position.
// NULL is handled by DuckDB's NULL-strict operator semantics (folds
// the whole predicate to NULL -> no rows), not by our walker.

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_TrivialFalse) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddChild<irs::Empty>(expected);
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ false", columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_TrivialTrue) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddChild<irs::All>(expected);
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ true", columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_TrivialOrAll) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_group = AddDisjunction(expected);
  AddTermFilter<std::string_view>(or_group, 1, std::string_view{"x"});
  AddChild<irs::All>(or_group);
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ ('x'::TSQUERY || true)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_TrivialOrFalse) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_group = AddDisjunction(expected);
  AddTermFilter<std::string_view>(or_group, 1, std::string_view{"x"});
  AddChild<irs::Empty>(or_group);
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ ('x'::TSQUERY || false)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_TrivialAndFalse) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto and_group = AddConjunction(expected);
  AddTermFilter<std::string_view>(and_group, 1, std::string_view{"x"});
  AddChild<irs::Empty>(and_group);
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ ('x'::TSQUERY && false)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_TrivialAndTrue) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto and_group = AddConjunction(expected);
  AddTermFilter<std::string_view>(and_group, 1, std::string_view{"x"});
  AddChild<irs::All>(and_group);
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ ('x'::TSQUERY && true)",
               columns, true);
}

// Bool on the LHS of a binary combinator -- commutative shape.

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_TrivialBoolOrTsquery) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_group = AddDisjunction(expected);
  AddChild<irs::All>(or_group);
  AddTermFilter<std::string_view>(or_group, 1, std::string_view{"x"});
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ (true || 'x'::TSQUERY)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_TrivialBoolAndTsquery) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto and_group = AddConjunction(expected);
  AddChild<irs::Empty>(and_group);
  AddTermFilter<std::string_view>(and_group, 1, std::string_view{"x"});
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ (false && 'x'::TSQUERY)",
               columns, true);
}

// Nested compounds with bool legs.

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_TrivialOrAndCompound) {
  // (true || 'x') && 'y' -- the inner Or has the bool All leg, the
  // outer And combines that with another term.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto and_group = AddConjunction(expected);
  auto inner_or = AddDisjunction(and_group);
  AddChild<irs::All>(inner_or);
  AddTermFilter<std::string_view>(inner_or, 1, std::string_view{"x"});
  AddTermFilter<std::string_view>(and_group, 1, std::string_view{"y"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ ((true || 'x'::TSQUERY) && 'y'::TSQUERY)",
    columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_TrivialBothBoolsOr) {
  // true || false -- both legs trivial; walker emits Or{All, Empty}.
  // (DuckDB doesn't pre-fold this because the operator is our stub.)
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_group = AddDisjunction(expected);
  AddChild<irs::All>(or_group);
  AddChild<irs::Empty>(or_group);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ (true::TSQUERY || false::TSQUERY)",
               columns, true);
}

// `ts_compound(must, must_not, should [, min_should_match])` --
// Elasticsearch-style bool query.

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CompoundMustOnly) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto and_filter = AddConjunction(expected);
  AddTermFilter<std::string_view>(and_filter, 1, std::string_view{"x"});
  AddTermFilter<std::string_view>(and_filter, 1, std::string_view{"y"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "ts_compound(['x'::TSQUERY, 'y'::TSQUERY], NULL, NULL)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CompoundMustSingleClause) {
  // Single TSQUERY without list wrapping.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto and_filter = AddConjunction(expected);
  AddTermFilter<std::string_view>(and_filter, 1, std::string_view{"x"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "ts_compound('x'::TSQUERY, NULL, NULL)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CompoundMustNotOnly) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto and_filter = AddConjunction(expected);
  auto not_filter = AddNegation(and_filter);
  AddTermFilter<std::string_view>(not_filter, 1, std::string_view{"x"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "ts_compound(NULL, 'x'::TSQUERY, NULL)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CompoundShouldOnly) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto group = AddConjunction(expected);
  AddTermFilter<std::string_view>(Optional(group), 1, std::string_view{"x"});
  AddTermFilter<std::string_view>(Optional(group), 1, std::string_view{"y"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "ts_compound(NULL, NULL, ['x'::TSQUERY, 'y'::TSQUERY])",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CompoundShouldMin2) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto group = AddConjunction(expected);
  AddTermFilter<std::string_view>(Optional(group), 1, std::string_view{"a"});
  AddTermFilter<std::string_view>(Optional(group), 1, std::string_view{"b"});
  AddTermFilter<std::string_view>(Optional(group), 1, std::string_view{"c"});
  sdb::connector::SetMinMatch(*group.node, 2);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "ts_compound(NULL, NULL, "
               "['a'::TSQUERY, 'b'::TSQUERY, 'c'::TSQUERY], 2)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CompoundShouldMinOutOfRange) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "ts_compound(NULL, NULL, ['a'::TSQUERY, 'b'::TSQUERY], 5)",
               columns, false, IdentityAnalyzerProvider,
               "min_should_match must be in");
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CompoundShouldMinNoShould) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "ts_compound('x'::TSQUERY, NULL, NULL, 2)",
               columns, false, IdentityAnalyzerProvider,
               "min_should_match makes no sense");
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CompoundAllEmpty) {
  // All buckets empty -> Empty filter (matches no rows). Mirrors the
  // SQL NULL semantics of `b @@ NULL` -- no error, just zero rows.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddChild<irs::Empty>(expected);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_compound(NULL, NULL, NULL)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CompoundFull) {
  // All three buckets populated: must=[x, y], must_not=z, should=[a, b].
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto group = AddConjunction(expected);
  AddTermFilter<std::string_view>(Required(group), 1, std::string_view{"x"});
  AddTermFilter<std::string_view>(Required(group), 1, std::string_view{"y"});
  AddTermFilter<std::string_view>(AddNegation(group), 1, std::string_view{"z"});
  AddTermFilter<std::string_view>(Optional(group), 1, std::string_view{"a"});
  AddTermFilter<std::string_view>(Optional(group), 1, std::string_view{"b"});
  sdb::connector::SetMinMatch(*group.node, 1);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_compound("
               "['x'::TSQUERY, 'y'::TSQUERY], "
               "'z'::TSQUERY, "
               "['a'::TSQUERY, 'b'::TSQUERY])",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CompoundCommutative) {
  // ts_compound(...) on the LHS of @@.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto and_filter = AddConjunction(expected);
  AddTermFilter<std::string_view>(and_filter, 1, std::string_view{"x"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE ts_compound('x'::TSQUERY, NULL, NULL) @@ b",
    columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CompoundBoostCast) {
  // ts_compound(...)::boost(K) puts boost K on the top And.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto and_filter = AddConjunction(expected);
  and_filter.node->SetBoost(2.5f);
  AddTermFilter<std::string_view>(and_filter, 1, std::string_view{"x"});
  AddTermFilter<std::string_view>(and_filter, 1, std::string_view{"y"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_compound("
               "['x'::TSQUERY, 'y'::TSQUERY], NULL, NULL)::boost(2.5)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CompoundTokenizeCast) {
  // ts_compound(ts_phrase('q f'))::tokenize('keyword') -- tokenizer
  // override applies to every clause's recursion. Phrase emits one raw-bytes
  // part.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto and_filter = AddConjunction(expected);
  auto& phrase = AddChild<irs::ByPhrase>(and_filter);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"quick fox"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ "
    "ts_compound(ts_phrase('quick fox'), NULL, NULL)::tokenize('keyword')",
    columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CompoundPerClauseTokenize) {
  // Per-clause modifier cast applies only to that clause's subtree.
  // must = ts_phrase('q f')::tokenize('keyword') -> raw-bytes phrase part.
  // must_not = ts_phrase('z') -> uses the column analyzer (segmentation).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto and_filter = AddConjunction(expected);
  // must clause -- identity-tokenized phrase.
  auto& phrase_must = AddChild<irs::ByPhrase>(and_filter);
  *phrase_must.mutable_field_id() = ExpectedFieldId(1);
  phrase_must.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"quick fox"});
  // must_not clause -- segmentation analyzer.
  auto not_filter = AddNegation(and_filter);
  AddPhraseFilter(not_filter, 1, {"z"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_compound("
               "ts_phrase('quick fox')::tokenize('keyword'), "
               "ts_phrase('z'), NULL)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest,
       test_TSQueryMatch_CompoundArbitraryClauseShapes) {
  // must = ts_phrase('a') || 'b' (combinator), must_not = ts_lt('z') (range
  // constructor), should = ['x', 'y'] (bare-string list auto-lifted).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto group = AddConjunction(expected);
  // must: a disjunction of ts_phrase('a') and term('b').
  auto or_must = AddDisjunction(group);
  AddPhraseFilter(or_must, 1, {"a"});
  AddTermFilter<std::string_view>(or_must, 1, std::string_view{"b"});
  // must_not: ByRange (string lower=open, upper=z exclusive).
  AddRangeFilter<std::string_view>(AddNegation(group), 1, std::nullopt, false,
                                   std::string_view{"z"}, false);
  // should: term('x'), term('y') in the group's own optional bucket.
  AddTermFilter<std::string_view>(Optional(group), 1, std::string_view{"x"});
  AddTermFilter<std::string_view>(Optional(group), 1, std::string_view{"y"});
  sdb::connector::SetMinMatch(*group.node, 1);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_compound("
               "ts_phrase('a') || 'b', ts_lt('z'), ['x', 'y'])",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CompoundWithCaretBoost) {
  // Per-clause `^` boost inside the must-list. Works because `^`
  // returns TSQUERY (not TOK) so `[expr ^ K, expr]` is LIST(TSQUERY).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto and_filter = AddConjunction(expected);
  AddTermFilter<std::string_view>(and_filter, 1, std::string_view{"x"})
    .SetBoost(2.0f);
  AddTermFilter<std::string_view>(and_filter, 1, std::string_view{"y"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_compound("
               "['x'::TSQUERY ^ 2.0, 'y'::TSQUERY], NULL, NULL)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CompoundNested) {
  // compound nested as a clause inside another compound.
  // outer must = ts_compound(must='a', must_not=NULL, should='b')
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto outer = AddConjunction(expected);
  // outer's must: inner compound.
  auto inner = AddConjunction(outer);
  AddTermFilter<std::string_view>(Required(inner), 1, std::string_view{"a"});
  AddTermFilter<std::string_view>(Optional(inner), 1, std::string_view{"b"});
  sdb::connector::SetMinMatch(*inner.node, 1);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_compound("
               "ts_compound('a'::TSQUERY, NULL, 'b'::TSQUERY), "
               "NULL, NULL)",
               columns, true);
}

// ===========================================================================
// `@@` TSQUERY surface (v1 redesign)
//
// The stubs registered in search.cpp are claimed at bind time by the filter
// builder. Tests here lock down the dispatch for the primary surface:
//
//  - operators: @@, ||, &&, !!, ##, ^
//  - unprefixed constructors: PHRASE, LIKE, PREFIX, LEVENSHTEIN, ANY_OF, ALL_OF
//  - PG-compat: plainto_tsquery, phraseto_tsquery, tsquery_phrase
//  - commutative @@ (column on either side)
//
// Deferred / NOT covered yet (return errors):
//  - to_tsquery (Lucene parser)
//  - websearch_to_tsquery (mini-parser)
//  - ts_tokenize(text, analyzer) / ::tokenize(name) cast
//  - Bare-string tokenisation through column analyzer (currently a raw term)
//  - Term-set optimisation for ANY_OF / ALL_OF
// ===========================================================================

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_Phrase) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddPhraseFilter(expected, 1, {"quick", "brown", "fox"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_phrase('quick brown fox')",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_BareStringIsTerm) {
  // v1: bare string is a raw ByTerm (no tokenisation yet).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"quick"});
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ 'quick'", columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_OrOfPhrases) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddPhraseFilter(or_filter, 1, {"quick", "brown"});
  AddPhraseFilter(or_filter, 1, {"lazy", "dog"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "(ts_phrase('quick brown') || ts_phrase('lazy dog'))",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_AndOfPhrases) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto and_filter = AddConjunction(expected);
  AddPhraseFilter(and_filter, 1, {"quick", "brown"});
  AddPhraseFilter(and_filter, 1, {"lazy", "dog"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "(ts_phrase('quick brown') && ts_phrase('lazy dog'))",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_Not) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(AddNegation(expected), 1,
                                  std::string_view{"spam"});
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ !!'spam'", columns,
               true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_BoostOperator) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"quick"})
    .SetBoost(2.0f);
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ 'quick'::TSQUERY ^ 2.0",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CommutativeLhsLiteral) {
  // `'quick' @@ b` -- column is on RHS. Same filter tree as `b @@ 'quick'`.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"quick"});
  AssertFilter(expected, "SELECT * FROM foo WHERE 'quick' @@ b", columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CommutativeLhsPhrase) {
  // ts_phrase(...) @@ b -- mirrors test_TSQueryMatch_Phrase.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddPhraseFilter(expected, 1, {"quick", "brown", "fox"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE ts_phrase('quick brown fox') @@ b",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CommutativeLhsOr) {
  // (PHRASE || PHRASE) @@ b -- mirrors test_TSQueryMatch_OrOfPhrases.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddPhraseFilter(or_filter, 1, {"quick", "brown"});
  AddPhraseFilter(or_filter, 1, {"lazy", "dog"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE "
               "(ts_phrase('quick brown') || ts_phrase('lazy dog')) @@ b",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CommutativeLhsAnd) {
  // (PHRASE && PHRASE) @@ b -- mirrors test_TSQueryMatch_AndOfPhrases.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto and_filter = AddConjunction(expected);
  AddPhraseFilter(and_filter, 1, {"quick", "brown"});
  AddPhraseFilter(and_filter, 1, {"lazy", "dog"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE "
               "(ts_phrase('quick brown') && ts_phrase('lazy dog')) @@ b",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CommutativeLhsAnyOf) {
  // ts_any([..::TSQUERY]) @@ b -- list form on LHS, column on RHS.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddTermFilter<std::string_view>(or_filter, 1, std::string_view{"a"});
  AddTermFilter<std::string_view>(or_filter, 1, std::string_view{"b"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE "
               "ts_any(['a'::TSQUERY, 'b'::TSQUERY]) @@ b",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CommutativeLhsAnyOfList) {
  // ts_any([list]) @@ b -- bare-string list form on LHS.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddTermFilter<std::string_view>(or_filter, 1, std::string_view{"a"});
  AddTermFilter<std::string_view>(or_filter, 1, std::string_view{"b"});
  AssertFilter(expected, "SELECT * FROM foo WHERE ts_any(['a', 'b']) @@ b",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CommutativeLhsPhraseSeq) {
  // 'a' ## 1 ## 'b' @@ b -- bare-string ## with column on RHS.
  // Mirrors test_TSQueryMatch_PhraseSeqExactGap. SegmentationAnalyzer
  // is required because ## emits a phrase that needs Pos+Freq features.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.mutable_options()->push_back<irs::ByTermOptions>(0, 0).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"a"});
  phrase.mutable_options()->push_back<irs::ByTermOptions>(2, 2).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"b"});
  AssertFilter(expected, "SELECT * FROM foo WHERE ('a' ## 1 ## 'b') @@ b",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CommutativeLhsBoost) {
  // (PHRASE ^ 2.0) @@ b -- mirrors test_TSQueryMatch_BoostOperator.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"quick"})
    .SetBoost(2.0f);
  AssertFilter(expected, "SELECT * FROM foo WHERE 'quick'::TSQUERY ^ 2.0 @@ b",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CommutativeLhsLike) {
  // ts_like(pattern) @@ b -- mirrors test_TSQueryMatch_LikeWildcard.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddLikeFilter(expected, 1, std::string_view{"quic%"});
  AssertFilter(expected, "SELECT * FROM foo WHERE ts_like('quic%') @@ b",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CommutativeLhsToTsquery) {
  // to_tsquery(...) @@ b -- mirrors test_TSQueryMatch_ToTsqueryAnd.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto mixed = AddConjunction(expected);
  AddTermFilter<std::string_view>(Required(mixed), 1,
                                  std::string_view{"quick"});
  AddTermFilter<std::string_view>(Required(mixed), 1,
                                  std::string_view{"brown"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE to_tsquery('quick AND brown') @@ b",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CommutativeLhsTokenizerCast) {
  // 'foo'::tokenize('keyword') @@ b -- mirrors
  // test_TSQueryMatch_TokenizerCastIdentity.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"quick fox"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE 'quick fox'::tokenize('keyword') @@ b",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_CommutativeAmbiguousColumns) {
  // Both sides are indexed VARCHAR columns -- bind-time error.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"},
    {.id = 2, .type = duckdb::LogicalType::VARCHAR, .name = "c"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ c", columns, false,
               IdentityAnalyzerProvider,
               "@@ has column references on both sides");
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_LikeWildcard) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddLikeFilter(expected, 1, std::string_view{"quic%"});
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ ts_like('quic%')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_Prefix) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddPrefixFilter(expected, 1, std::string_view{"qu"});
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ ts_starts_with('qu')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_Regexp) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRegexpFilter(expected, 1, std::string_view{"qu.*ck"});
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ ts_regexp('qu.*ck')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_RegexpPerlExplicit) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRegexpFilter(expected, 1, std::string_view{"\\d+"},
                  irs::RegexpSyntax::Perl);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_regexp('\\d+', 'perl')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_RegexpPosix) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRegexpFilter(expected, 1, std::string_view{"[[:alpha:]]+"},
                  irs::RegexpSyntax::PosixEre);
  AssertFilter(
    expected, "SELECT * FROM foo WHERE b @@ ts_regexp('[[:alpha:]]+', 'posix')",
    columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_RegexpSyntaxCaseInsensitive) {
  // Syntax names are matched case-insensitively.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRegexpFilter(expected, 1, std::string_view{"abc"},
                  irs::RegexpSyntax::PosixEre);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_regexp('abc', 'POSIX')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_RegexpUnknownSyntax) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE b @@ ts_regexp('abc', 'pcre')", columns,
               false, IdentityAnalyzerProvider,
               "ts_regexp syntax must be one of");
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_RegexpNonVarcharColumn) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "b"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE b @@ ts_regexp('abc')", columns, false,
               IdentityAnalyzerProvider, "ts_regexp field is not VARCHAR");
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_RegexpUnderNot) {
  // Negated regexp: NOT ts_regexp('foo.*').
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  expected.Add(irs::CreateByRegexp(
                 TestAccount(), ExpectedFieldId(1), irs::StringLayout::kStrings,
                 irs::ViewCast<irs::byte_type>(std::string_view{"foo.*"})),
               irs::Occur::MustNot);
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ !!ts_regexp('foo.*')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_Levenshtein) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddEditDistanceFilter(expected, 1, std::string_view{"quikc"}, 2, true);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_levenshtein('quikc', 2)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_RangeVarchar) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<std::string_view>(expected, 1, std::string_view{"a"}, true,
                                   std::string_view{"f"}, false);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_between('a', 'f', true, false)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_RangeVarcharOpenLeft) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<std::string_view>(expected, 1, std::nullopt, false,
                                   std::string_view{"m"}, true);
  AssertFilter(
    expected, "SELECT * FROM foo WHERE b @@ ts_between(NULL, 'm', false, true)",
    columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_RangeVarcharOpenRight) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<std::string_view>(expected, 1, std::string_view{"a"}, false,
                                   std::nullopt, false);
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ ts_between('a', NULL, false, false)", columns,
    true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_RangeInt) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<int32_t>(expected, 1, 10, true, 100, false);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_between(10, 100, true, false)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_RangeBool) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::BOOLEAN, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto either = AddDisjunction(expected);
  AddTermFilter<bool>(either, 1, false);
  AddTermFilter<bool>(either, 1, true);
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ ts_between(false, true, true, true)", columns,
    true);
  irs::BooleanFilter only_true{TestAccount()};
  AddTermFilter<bool>(only_true, 1, true);
  AssertFilter(
    only_true,
    "SELECT * FROM foo WHERE b @@ ts_between(false, true, false, true)",
    columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_RangeBothNullMatchesAll) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddChild<irs::All>(expected);
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ ts_between(NULL, NULL, false, false)",
    columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_RangePhrasePart) {
  // 'a' ## ts_between('b', 'd', true, true) -- RANGE as phrase part
  // emits a ByRangeOptions slot at the phrase position.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.mutable_options()->push_back<irs::ByTermOptions>(0, 0).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"a"});
  auto& rng_opts =
    phrase.mutable_options()->push_back<irs::ByRangeOptions>(1, 1);
  rng_opts.range.min.assign(
    irs::ViewCast<irs::byte_type>(std::string_view{"b"}));
  rng_opts.range.min_type = irs::BoundType::Inclusive;
  rng_opts.range.max.assign(
    irs::ViewCast<irs::byte_type>(std::string_view{"d"}));
  rng_opts.range.max_type = irs::BoundType::Inclusive;
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "('a'::TSQUERY ## ts_between('b', 'd', true, true))",
               columns, true, SegmentationAnalyzerProvider);
}

// ---------------------------------------------------------------------------
// RANGE negative cases. Mismatched min/max types and value-vs-column
// type mismatches are bind-time errors (throw InvalidInputException).
// ---------------------------------------------------------------------------

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_RangeMismatchedVarcharInt) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE b @@ ts_between('a', 5, true, true)",
               columns, false, IdentityAnalyzerProvider,
               "ts_between bounds have mismatched types");
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_RangeMismatchedIntVarchar) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "b"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE b @@ ts_between(1, 'foo', true, true)",
               columns, false, IdentityAnalyzerProvider,
               "ts_between bounds have mismatched types");
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_RangeMismatchedBoolInt) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::BOOLEAN, .name = "b"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE b @@ ts_between(false, 1, true, true)",
               columns, false, IdentityAnalyzerProvider,
               "ts_between bounds have mismatched types");
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_RangeMismatchedVarcharBool) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE b @@ ts_between('a', true, true, true)",
               columns, false, IdentityAnalyzerProvider,
               "ts_between bounds have mismatched types");
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_RangeIntBigintWidths) {
  // Constant folding renders both bounds back to plain integer literals,
  // so mixed literal WIDTHS normalize instead of tripping the strict
  // type-identity rule; genuine class mixes (string vs number, bool vs
  // number) still error -- see the Mismatch tests above.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<int32_t>(expected, 1, 1, true, 100, true);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "ts_between(1::INTEGER, 100::BIGINT, true, true)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest,
       test_TSQueryMatch_RangeColumnMismatchVarcharVsInt) {
  // Bounds are VARCHAR but column is INTEGER -- column-vs-value type
  // mismatch (different from min/max mismatch).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "b"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE b @@ ts_between('a', 'z', true, true)",
               columns, false, IdentityAnalyzerProvider,
               "incompatible with column type");
}

TEST_F(SearchFilterBuilderTest,
       test_TSQueryMatch_RangeColumnMismatchIntVsVarchar) {
  // Bounds are INTEGER but column is VARCHAR.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE b @@ ts_between(1, 100, true, true)",
               columns, false, IdentityAnalyzerProvider,
               "incompatible with column type");
}

TEST_F(SearchFilterBuilderTest,
       test_TSQueryMatch_RangeOnlyOneBoundColumnMismatch) {
  // Type-mismatch check uses the non-NULL bound when one side is NULL;
  // INT bound + NULL bound on a VARCHAR column should still error.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE b @@ ts_between(NULL, 5, false, true)",
               columns, false, IdentityAnalyzerProvider,
               "incompatible with column type");
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_RangeNonIdentityVarchar) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<std::string_view>(expected, 1, std::string_view{"a"}, true,
                                   std::string_view{"m"}, true);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_between('A', 'M', true, true)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_RangePhraseNumericRejected) {
  // Inside ##, only VARCHAR bounds are meaningful (phrase positions
  // live on the analyzed text field). Numeric bounds throw.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE b @@ "
               "('a'::TSQUERY ## ts_between(1, 5, true, true))",
               columns, false, SegmentationAnalyzerProvider,
               "## ts_between phrase part requires VARCHAR bounds");
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_RangePhraseBoolRejected) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE b @@ "
               "('a'::TSQUERY ## ts_between(false, true, true, true))",
               columns, false, SegmentationAnalyzerProvider,
               "## ts_between phrase part requires VARCHAR bounds");
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_RangeIntExclusiveBoth) {
  // Exclusive bounds on numeric: a > 1 AND a < 5.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<int32_t>(expected, 1, 1, false, 5, false);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_between(1, 5, false, false)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_RangeIntInclusiveExclusive) {
  // Mixed inclusivity: a >= 1 AND a < 5.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<int32_t>(expected, 1, 1, true, 5, false);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_between(1, 5, true, false)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_RangeBigint) {
  // BIGINT column accepts BIGINT bounds.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::BIGINT, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<int64_t>(expected, 1, int64_t{10}, true, int64_t{100}, true);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "ts_between(10::BIGINT, 100::BIGINT, true, true)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_RangeDouble) {
  // DOUBLE column accepts DOUBLE bounds.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::DOUBLE, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRangeFilter<double>(expected, 1, 1.5, true, 9.5, false);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_between(1.5, 9.5, true, false)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_RangeBoolOpenRight) {
  // Open-right BOOLEAN range from `false`: both values.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::BOOLEAN, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto either = AddDisjunction(expected);
  AddTermFilter<bool>(either, 1, false);
  AddTermFilter<bool>(either, 1, true);
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ ts_between(false, NULL, true, false)",
    columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_AnyOfTsqueryList) {
  // ts_any([..::TSQUERY]) -- list of explicitly-typed TSQUERYs.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddTermFilter<std::string_view>(or_filter, 1, std::string_view{"quick"});
  AddTermFilter<std::string_view>(or_filter, 1, std::string_view{"fox"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_any(['quick'::TSQUERY, "
               "'fox'::TSQUERY])",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_AllOfTsqueryList) {
  // ts_all([..::TSQUERY]) -- list of explicitly-typed TSQUERYs.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto and_filter = AddConjunction(expected);
  AddTermFilter<std::string_view>(and_filter, 1, std::string_view{"quick"});
  AddTermFilter<std::string_view>(and_filter, 1, std::string_view{"brown"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_all(['quick'::TSQUERY, "
               "'brown'::TSQUERY])",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_AnyOfBareStringList) {
  // ts_any([bare strings]) -- the registered VARCHAR[] -> TSQUERY[]
  // list cast lifts each element via the implicit VARCHAR -> TSQUERY
  // scalar cast.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddTermFilter<std::string_view>(or_filter, 1, std::string_view{"quick"});
  AddTermFilter<std::string_view>(or_filter, 1, std::string_view{"fox"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_any(['quick', 'fox'])", columns,
               true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_AnyOfTsqueryArray) {
  // ts_any(CAST(... AS TSQUERY[N])) -- fixed-length ARRAY input.
  // Routes through the unsized-ARRAY function overload and the ARRAY
  // branch of the filter-builder dispatch.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddTermFilter<std::string_view>(or_filter, 1, std::string_view{"quick"});
  AddTermFilter<std::string_view>(or_filter, 1, std::string_view{"fox"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "ts_any(CAST(['quick'::TSQUERY, 'fox'::TSQUERY] AS TSQUERY[2]))",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_AllOfTsqueryArray) {
  // ts_all(CAST(... AS TSQUERY[N])) -- ARRAY input on the AND side.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto and_filter = AddConjunction(expected);
  AddTermFilter<std::string_view>(and_filter, 1, std::string_view{"quick"});
  AddTermFilter<std::string_view>(and_filter, 1, std::string_view{"brown"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ "
    "ts_all(CAST(['quick'::TSQUERY, 'brown'::TSQUERY] AS TSQUERY[2]))",
    columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_AllOfBareStringList) {
  // ts_all([bare strings]) via VARCHAR[] -> TSQUERY[] list cast.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto and_filter = AddConjunction(expected);
  AddTermFilter<std::string_view>(and_filter, 1, std::string_view{"quick"});
  AddTermFilter<std::string_view>(and_filter, 1, std::string_view{"brown"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_all(['quick', 'brown'])",
               columns, true);
}

TEST_F(SearchFilterBuilderTest,
       test_TSQueryMatch_CommutativeLhsAnyOfBareStringList) {
  // ts_any([bare strings]) @@ b -- column on RHS.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddTermFilter<std::string_view>(or_filter, 1, std::string_view{"a"});
  AddTermFilter<std::string_view>(or_filter, 1, std::string_view{"b"});
  AssertFilter(expected, "SELECT * FROM foo WHERE ts_any(['a', 'b']) @@ b",
               columns, true);
}

TEST_F(SearchFilterBuilderTest,
       test_TSQueryMatch_CommutativeLhsAllOfBareStringList) {
  // ts_all([bare strings]) @@ b.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto and_filter = AddConjunction(expected);
  AddTermFilter<std::string_view>(and_filter, 1, std::string_view{"a"});
  AddTermFilter<std::string_view>(and_filter, 1, std::string_view{"b"});
  AssertFilter(expected, "SELECT * FROM foo WHERE ts_all(['a', 'b']) @@ b",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_AnyOfList) {
  // ts_any([list]) -- explicit list form. Equivalent to variadic.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddTermFilter<std::string_view>(or_filter, 1, std::string_view{"a"});
  AddTermFilter<std::string_view>(or_filter, 1, std::string_view{"b"});
  AddTermFilter<std::string_view>(or_filter, 1, std::string_view{"c"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "ts_any(['a'::TSQUERY, 'b'::TSQUERY, 'c'::TSQUERY])",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_AnyOfListMinMatch) {
  // ts_any([list], min_match) -- min_match=2 means at least 2 of 3
  // alternatives must match. Encoded as the node's min-should-match.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddTermFilter<std::string_view>(or_filter, 1, std::string_view{"a"});
  AddTermFilter<std::string_view>(or_filter, 1, std::string_view{"b"});
  AddTermFilter<std::string_view>(or_filter, 1, std::string_view{"c"});
  sdb::connector::SetMinMatch(*or_filter.node, 2);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "ts_any(['a', 'b', 'c'], 2)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_AllOfList) {
  // ts_all([list]) -- explicit list form, no min_match.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto and_filter = AddConjunction(expected);
  AddTermFilter<std::string_view>(and_filter, 1, std::string_view{"x"});
  AddTermFilter<std::string_view>(and_filter, 1, std::string_view{"y"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "ts_all(['x'::TSQUERY, 'y'::TSQUERY])",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_AnyOfMinExceedsArgs) {
  // min_match exceeds number of args -> bind-time error.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ ts_any(['a', 'b'], 5)",
               columns, false, IdentityAnalyzerProvider, "min_match");
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_AllOfRejectsMinMatchArg) {
  // ALL_OF doesn't accept a min_match argument (no `(list, int)` arm).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ ts_all(['x', 'y'], 1)",
               columns, false);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_ToTsqueryTerm) {
  // to_tsquery('quick') -- single term via the Lucene parser. Identity
  // analyzer keeps the term raw.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto mixed = AddConjunction(expected);
  AddTermFilter<std::string_view>(Optional(mixed), 1,
                                  std::string_view{"quick"});
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ to_tsquery('quick')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_ToTsqueryAnd) {
  // to_tsquery('quick AND brown') -- conjunction via Lucene's AND.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto mixed = AddConjunction(expected);
  AddTermFilter<std::string_view>(Required(mixed), 1,
                                  std::string_view{"quick"});
  AddTermFilter<std::string_view>(Required(mixed), 1,
                                  std::string_view{"brown"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ to_tsquery('quick AND brown')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_ToTsqueryOr) {
  // to_tsquery('quick OR brown') -- disjunction via Lucene's OR.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto mixed = AddConjunction(expected);
  AddTermFilter<std::string_view>(Optional(mixed), 1,
                                  std::string_view{"quick"});
  AddTermFilter<std::string_view>(Optional(mixed), 1,
                                  std::string_view{"brown"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ to_tsquery('quick OR brown')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_ToTsqueryError) {
  // Bad Lucene syntax surfaces as a bind-time error.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ to_tsquery('AND AND AND')",
               columns, false, IdentityAnalyzerProvider, "to_tsquery");
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_PhraseToTsquery) {
  // phraseto_tsquery shares PHRASE's body.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddPhraseFilter(expected, 1, {"quick", "brown"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ phraseto_tsquery('quick brown')",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_PhraseSeqExactGap) {
  // 'a' ## 2 ## 'b' -- bare INTEGER gap operand (no FTS_NEAR).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.mutable_options()->push_back<irs::ByTermOptions>(0, 0).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"a"});
  phrase.mutable_options()->push_back<irs::ByTermOptions>(3, 3).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"b"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ ('a'::TSQUERY ## 2 ## 'b'::TSQUERY)", columns,
    true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_PhraseSeqInterval) {
  // 'a' ## [1, 3] ## 'b' -- bare INTEGER[] interval gap.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.mutable_options()->push_back<irs::ByTermOptions>(0, 0).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"a"});
  phrase.mutable_options()->push_back<irs::ByTermOptions>(2, 4).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"b"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "('a'::TSQUERY ## [1, 3] ## 'b'::TSQUERY)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_PhraseSeqIntervalArray) {
  // 'a' ## CAST([1, 3] AS INTEGER[2]) ## 'b' -- ARRAY (not LIST) interval
  // gap.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.mutable_options()->push_back<irs::ByTermOptions>(0, 0).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"a"});
  phrase.mutable_options()->push_back<irs::ByTermOptions>(2, 4).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"b"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "('a'::TSQUERY ## CAST([1, 3] AS INTEGER[2]) ## 'b'::TSQUERY)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_PhraseSeqAnyOfPart) {
  // 'a' ## ts_any(['b', 'c']) -- ANY_OF as phrase part maps to a
  // TermSetOptions slot at the phrase position with min_match=1.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.mutable_options()->push_back<irs::ByTermOptions>(0, 0).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"a"});
  auto& terms = phrase.mutable_options()->push_back<irs::TermSetOptions>(1, 1);
  terms.terms.push_back("b");
  terms.terms.push_back("c");
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "('a'::TSQUERY ## ts_any(['b', 'c']))",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_PhraseSeqAnyOfPartExplicit1) {
  // 'a' ## ts_any(['b', 'c'], 1) -- explicit min_match=1 is allowed
  // and is the only accepted form besides the no-min_match default.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.mutable_options()->push_back<irs::ByTermOptions>(0, 0).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"a"});
  auto& terms = phrase.mutable_options()->push_back<irs::TermSetOptions>(1, 1);
  terms.terms.push_back("b");
  terms.terms.push_back("c");
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "('a'::TSQUERY ## ts_any(['b', 'c'], 1))",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest,
       test_TSQueryMatch_PhraseSeqAnyOfPartMinMatchRejected) {
  // ANY_OF with min_match > 1 inside ## is rejected: a phrase position
  // can match only one token, so min_match > 1 is unsatisfiable.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE b @@ "
               "('a'::TSQUERY ## ts_any(['b', 'c'], 2))",
               columns, false, SegmentationAnalyzerProvider,
               "ts_any phrase part requires min_match=1");
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_PhraseSeqAllOfPartRejected) {
  // ALL_OF as a phrase part is rejected (same reason as ANY_OF
  // with min_match > 1: a phrase position holds at most one token).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE b @@ "
               "('a'::TSQUERY ## ts_all(['b', 'c']))",
               columns, false, SegmentationAnalyzerProvider,
               "ts_all phrase part is not supported");
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_TsqueryPhraseFunction) {
  // tsquery_phrase(ts_phrase('hello'), ts_phrase('world'), 3) -- function
  // form of ##.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.mutable_options()->push_back<irs::ByTermOptions>(0, 0).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"hello"});
  phrase.mutable_options()->push_back<irs::ByTermOptions>(3, 3).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"world"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "tsquery_phrase(ts_phrase('hello'), ts_phrase('world'), 3)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_BitwiseOnIntegersUnchanged) {
  // Smoke test: non-FTS expressions continue to work.
  auto res = _conn.Query("SELECT 5 | 3");
  ASSERT_FALSE(res->HasError());
  ASSERT_EQ(res->GetTypes()[0].id(), duckdb::LogicalTypeId::INTEGER);
  auto chunk = res->Fetch();
  ASSERT_EQ(chunk->GetValue(0, 0).GetValue<int32_t>(), 7);

  auto res2 = _conn.Query("SELECT 'a' || 'b'");
  ASSERT_FALSE(res2->HasError());
  ASSERT_EQ(res2->GetTypes()[0].id(), duckdb::LogicalTypeId::VARCHAR);
  auto chunk2 = res2->Fetch();
  ASSERT_EQ(chunk2->GetValue(0, 0).GetValue<std::string>(), "ab");
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_BareMultiTokenOr) {
  // On a tokenising analyzer, a bare multi-word string produces a
  // term set counted to one (ANY_OF semantics). Matches rows
  // containing either token.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermsFilter<std::string_view>(expected, 1, {"quick", "fox"});
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ 'quick fox'", columns,
               true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_BareSingleTokenTerm) {
  // Single-token bare string stays one term clause (no term-set node).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"quick"});
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ 'quick'", columns, true,
               SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_TokenizeFunction) {
  // ts_tokenize(text) 1-arg is same as bare-string semantics.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermsFilter<std::string_view>(expected, 1, {"quick", "fox"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_tokenize('quick fox')", columns,
               true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_TokenizeIdentity) {
  // ts_tokenize(text, 'keyword') bypasses the column analyzer entirely
  // and emits a raw ByTerm -- matches the unsplit input string as-is.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"quick fox"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ ts_tokenize('quick fox', 'keyword')", columns,
    true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_TokenizerCastIdentity) {
  // 'foo'::tokenize('keyword') -- parameterized-type cast equivalent
  // to ts_tokenize(text, 'keyword'). Bypasses the column analyzer.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"quick fox"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ 'quick fox'::tokenize('keyword')",
               columns, true, SegmentationAnalyzerProvider);
}

// ts_phrase('text')::tokenize('keyword') -- the cast wraps a TSQUERY-typed
// expression. Two-alias scheme keeps the cast wrapper alive (TSQUERY ->
// TSQUERY_MODIFIER differs in alias, so DuckDB doesn't elide). Walker
// reads the modifier from the cast's return_type, sets sub_ctx.tokenizer,
// recurses into PHRASE which uses the override at its leaf. With
// 'keyword' override, PHRASE tokenises 'quick fox' through the identity
// analyzer -> single phrase part with raw bytes (vs the segmentation
// column's split tokens). The non-keyword catalog-resolved path is
// covered end-to-end in sqllogic.
TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_PhraseCastIdentity) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  // PHRASE under identity tokeniser: identity emits a single raw token
  // for the whole input string, so the phrase has one part.
  {
    auto& phrase = AddChild<irs::ByPhrase>(expected);
    *phrase.mutable_field_id() = ExpectedFieldId(1);
    phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
      irs::ViewCast<irs::byte_type>(std::string_view{"quick fox"});
  }
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_phrase('quick "
               "fox')::tokenize('keyword')",
               columns, true, SegmentationAnalyzerProvider);
}

// (ts_levenshtein(...))::tokenize('keyword') -- cast on a TSQUERY-returning
// constructor with an analyzer-aware tokeniser inside. Verifies the
// override flows into LEVENSHTEIN's term-tokenisation step (which
// normally goes through the column analyzer).
TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_LevenshteinCastIdentity) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddEditDistanceFilter(expected, 1, "Quikc", 1);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "ts_levenshtein('Quikc', 1)::tokenize('keyword')",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_TokenizerCastNullSugar) {
  // 'foo'::tokenize(NULL) is sugar for ::tokenize('keyword'): both
  // bypass the column analyzer and emit a single raw ByTerm.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"quick fox"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ 'quick fox'::tokenize(NULL)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_TokenizerCastNamedNoCatalog) {
  // 'foo'::tokenize('english') against a unit-test database has no
  // such tokenizer in its catalog, so ResolveTokenizerAnalyzer returns
  // an empty wrapper and the cast surfaces a "tokenizer not found"
  // bind error (ERRCODE_UNDEFINED_OBJECT). End-to-end coverage with
  // a real catalog lives in sqllogic.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ 'quick fox'::tokenize('english')",
               columns, false, SegmentationAnalyzerProvider,
               "tokenizer not found in catalog");
}

TEST_F(SearchFilterBuilderTest,
       test_TSQueryMatch_TokenizeNamedAnalyzerNoCatalog) {
  // 2-arg ts_tokenize(text, name): named analyzer requires a real catalog.
  // The unit-test database has no such tokenizer, so the
  // resolver returns null and the filter builder throws with
  // ERRCODE_UNDEFINED_OBJECT. End-to-end coverage with a real catalog
  // lives in sqllogic.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ ts_tokenize('quick fox', 'english')", columns,
    false, SegmentationAnalyzerProvider, "tokenizer not found in catalog");
}

// Array form: ts_any(ts_tokenize([list], 'keyword')) -- bypass column
// analyzer, each list element becomes one term clause with raw bytes.
// Two-element input -> a term set counted to one.
TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_AnyOfTokenizeListIdentity) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermsFilter<std::string_view>(
    expected, 1, {std::string_view{"foo"}, std::string_view{"bar"}});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_any(ts_tokenize(['foo', "
               "'bar'], 'keyword'))",
               columns, true, SegmentationAnalyzerProvider);
}

// Same as above but with a fixed-size VARCHAR[2] (ARRAY) input. Routes
// through the unsized-ARRAY TOKENIZE overload and the ARRAY branch of
// FromTokenizeListInAnyAllOf's child extraction.
TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_AnyOfTokenizeArrayIdentity) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermsFilter<std::string_view>(
    expected, 1, {std::string_view{"foo"}, std::string_view{"bar"}});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "ts_any(ts_tokenize(['foo', 'bar']::VARCHAR[2], 'keyword'))",
               columns, true, SegmentationAnalyzerProvider);
}

// Single-element identity collapses to ByTerm.
TEST_F(SearchFilterBuilderTest,
       test_TSQueryMatch_AnyOfTokenizeListIdentitySingle) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"foo"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ ts_any(ts_tokenize(['foo'], 'keyword'))",
    columns, true, SegmentationAnalyzerProvider);
}

// Ambient column analyzer (1-arg form): each input element runs through
// the column's analyzer, all produced tokens flatten into one term set
// counted to one.
TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_AnyOfTokenizeListAmbient) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermsFilter<std::string_view>(
    expected, 1, {std::string_view{"foo"}, std::string_view{"bar"}});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ ts_any(ts_tokenize(['Foo', 'Bar']))", columns,
    true, SegmentationAnalyzerProvider);
}

// ALL_OF: same flatten, but min_match=token-count so every token must
// be present. Two raw-identity tokens -> a term set requiring both.
TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_AllOfTokenizeListIdentity) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  {
    AddTermsFilter<std::string_view>(
      expected, 1, {std::string_view{"foo"}, std::string_view{"bar"}}, 2);
  }
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_all(ts_tokenize(['foo', "
               "'bar'], 'keyword'))",
               columns, true, SegmentationAnalyzerProvider);
}

// 2-arg ts_tokenize(text_array, name) requires a real catalog. The
// unit-test database has no such tokenizer, so the resolver
// returns null and the filter builder throws with
// ERRCODE_UNDEFINED_OBJECT.
TEST_F(SearchFilterBuilderTest,
       test_TSQueryMatch_AnyOfTokenizeListNamedNoCatalog) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_any(ts_tokenize(['foo','bar'], "
               "'english'))",
               columns, false, SegmentationAnalyzerProvider,
               "tokenizer not found in catalog");
}

// 'keyword' preserves multi-word inputs verbatim -- a single 'foo bar'
// element becomes a single ByTerm("foo bar"), no tokenisation. Confirms
// the identity path skips the analyzer split.
TEST_F(SearchFilterBuilderTest,
       test_TSQueryMatch_AnyOfTokenizeListIdentityKeepsSpaces) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"foo bar"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ ts_any(ts_tokenize(['foo bar'], 'keyword'))",
    columns, true, SegmentationAnalyzerProvider);
}

// Ambient analyzer + multi-token element: 'foo bar' splits to two
// tokens via the segmentation analyzer; combined with a sibling 'baz'
// element, the flattened list is [foo, bar, baz] under min_match=1.
TEST_F(SearchFilterBuilderTest,
       test_TSQueryMatch_AnyOfTokenizeListAmbientFlattens) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermsFilter<std::string_view>(
    expected, 1,
    {std::string_view{"foo"}, std::string_view{"bar"},
     std::string_view{"baz"}});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ ts_any(ts_tokenize(['Foo Bar', 'BAZ']))",
    columns, true, SegmentationAnalyzerProvider);
}

// NULL elements in the list are skipped.
TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_AnyOfTokenizeListSkipsNulls) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermsFilter<std::string_view>(
    expected, 1, {std::string_view{"foo"}, std::string_view{"bar"}});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "ts_any(ts_tokenize(['foo', NULL, 'bar'], 'keyword'))",
               columns, true, SegmentationAnalyzerProvider);
}

// Empty-after-tokenisation input -> Empty filter. Stop-word-style empty
// tokenisation is exercised here by passing a list of empty strings to
// the segmenting analyzer (it produces zero tokens).
TEST_F(SearchFilterBuilderTest,
       test_TSQueryMatch_AnyOfTokenizeListEmptyTokensYieldsEmpty) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddChild<irs::Empty>(expected);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_any(ts_tokenize(['', '   ']))",
               columns, true, SegmentationAnalyzerProvider);
}

// ANY_OF with explicit min_match >= 1 against an array TOKENIZE: forces
// at least N of the flattened tokens to match. min_match=2 with 3
// tokens behaves like a 2-of-3 disjunction.
TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_AnyOfTokenizeListMinMatch) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  {
    AddTermsFilter<std::string_view>(
      expected, 1,
      {std::string_view{"foo"}, std::string_view{"bar"},
       std::string_view{"baz"}},
      2);
  }
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "ts_any(ts_tokenize(['foo','bar','baz'], 'keyword'), 2)",
               columns, true, SegmentationAnalyzerProvider);
}

// Negation via NOT(b @@ ts_any(ts_tokenize(...))): the resulting term set
// lands in the enclosing node's must-not bucket.
TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_AnyOfTokenizeListWithNot) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto not_filter = AddNegation(expected);
  AddTermsFilter<std::string_view>(
    not_filter, 1, {std::string_view{"foo"}, std::string_view{"bar"}});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE NOT(b @@ "
               "ts_any(ts_tokenize(['foo','bar'], 'keyword')))",
               columns, true, SegmentationAnalyzerProvider);
}

// Direct top-level use of TOKENIZE-array (without ANY_OF/ALL_OF wrapper)
// is rejected at SQL bind time -- @@ expects scalar TSQUERY, not
// LIST(TSQUERY). The DuckDB binder surfaces a "no function matches"
// error before the filter builder sees anything.
TEST_F(SearchFilterBuilderTest,
       test_TSQueryMatch_TokenizeListBareRejectedByBinder) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_tokenize(['foo','bar'])",
               columns, false, SegmentationAnalyzerProvider);
}

// Non-constant array (e.g. the column itself) is rejected: v1 only
// supports constant-folded LIST(VARCHAR) inputs to the array form.
TEST_F(SearchFilterBuilderTest,
       test_TSQueryMatch_AnyOfTokenizeListNonConstRejected) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"},
    {.id = 2,
     .type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR),
     .name = "tags"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_any(ts_tokenize(tags))",
               columns, false, SegmentationAnalyzerProvider, "ts_tokenize");
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_PlainToTsqueryAnd) {
  // plainto_tsquery(text) = tokenise + AND of all tokens (min_match=count).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  {
    AddTermsFilter<std::string_view>(
      expected, 1, {std::string_view{"quick"}, std::string_view{"fox"}}, 2);
  }
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ plainto_tsquery('quick fox')",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_BareEmptyStopwordsEmpty) {
  // Bare string that yields 0 tokens after analysis is an empty filter.
  // Our segmentation analyzer produces tokens from whitespace-split;
  // an empty string produces no tokens.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddChild<irs::Empty>(expected);
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ ''", columns, true,
               SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_WebsearchSingleWord) {
  // Single bare word -- same as `col @@ 'quick'` via BuildFtsTokens.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"quick"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ websearch_to_tsquery('quick')",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_WebsearchAndOfWords) {
  // `quick brown` -> AND of two tokens (each wrapped in an
  // analyzer-driven leaf). Each bare word goes through BuildFtsTokens
  // which for single-token input emits ByTerm directly.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto and_group = AddConjunction(expected);
  AddTermFilter<std::string_view>(and_group, 1, std::string_view{"quick"});
  AddTermFilter<std::string_view>(and_group, 1, std::string_view{"brown"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ websearch_to_tsquery('quick brown')", columns,
    true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_WebsearchPhrase) {
  // Quoted phrase `"quick brown"` is a ByPhrase.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddPhraseFilter(expected, 1, {"quick", "brown"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ websearch_to_tsquery('\"quick brown\"')",
    columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_WebsearchHyphenatedWord) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto and_group = AddConjunction(expected);
  AddPhraseFilter(and_group, 1, {"wi", "fi"});
  AddTermFilter<std::string_view>(and_group, 1, std::string_view{"router"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ websearch_to_tsquery('wi-fi router')",
    columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_WebsearchOrChain) {
  // `quick OR fox` -> single group of OR'd atoms.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_group = AddDisjunction(expected);
  AddTermFilter<std::string_view>(or_group, 1, std::string_view{"quick"});
  AddTermFilter<std::string_view>(or_group, 1, std::string_view{"fox"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ websearch_to_tsquery('quick OR fox')",
    columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_WebsearchOrPrecedence) {
  // `quick OR fox brown` -> (quick OR fox) AND brown. OR binds tighter
  // than implicit AND.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto and_group = AddConjunction(expected);
  auto or_group = AddDisjunction(and_group);
  AddTermFilter<std::string_view>(or_group, 1, std::string_view{"quick"});
  AddTermFilter<std::string_view>(or_group, 1, std::string_view{"fox"});
  AddTermFilter<std::string_view>(and_group, 1, std::string_view{"brown"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ websearch_to_tsquery('quick OR fox brown')",
    columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_WebsearchNegation) {
  // `quick -spam` -> quick AND NOT spam.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto and_group = AddConjunction(expected);
  AddTermFilter<std::string_view>(and_group, 1, std::string_view{"quick"});
  AddTermFilter<std::string_view>(AddNegation(and_group), 1,
                                  std::string_view{"spam"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ websearch_to_tsquery('quick -spam')", columns,
    true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_WebsearchFullExample) {
  // `"Quick Fox" OR slow -spam` ->
  //   AND { OR { ByPhrase[quick, fox], ByTerm(slow) }, NOT ByTerm(spam) }
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto and_group = AddConjunction(expected);
  auto or_group = AddDisjunction(and_group);
  AddPhraseFilter(or_group, 1, {"quick", "fox"});
  AddTermFilter<std::string_view>(or_group, 1, std::string_view{"slow"});
  AddTermFilter<std::string_view>(AddNegation(and_group), 1,
                                  std::string_view{"spam"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "websearch_to_tsquery('\"Quick Fox\" OR slow -spam')",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryMatch_WebsearchEmpty) {
  // Empty input -> Empty filter (no match claim).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddChild<irs::Empty>(expected);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ websearch_to_tsquery('')", columns,
               true, SegmentationAnalyzerProvider);
}

// ===========================================================================
// SQL-native predicate sugar -- `<name>(col, args...)` rewrites at
// filter-build time to `col @@ <inner ts_*(...)>`. Each test asserts
// the predicate produces the exact same filter as the @@ equivalent.
// ===========================================================================

TEST_F(SearchFilterBuilderTest, test_PhraseMatches_eq_AtAtTsPhrase) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  AddPhraseFilter(expected, 1, {"quick", "brown", "fox"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE phrase_matches(category, 'quick brown fox')",
    columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_PhraseMatches_WithGap_eq_AtAtTsPhrase) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"quick"});
  phrase.mutable_options()->push_back<irs::ByTermOptions>(3, 3).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"fox"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE phrase_matches(category, 'quick', 2, 'fox')",
    columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_NGramMatches_eq_AtAtTsNGram) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddNGramSimilarityFilter(expected, 1, {"he", "el", "ll", "lo"});
  AssertFilter(expected, "SELECT * FROM foo WHERE ngram_matches(b, 'hello')",
               columns, true, NGramAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest,
       test_NGramMatches_WithThreshold_eq_AtAtTsNGram) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddNGramSimilarityFilter(expected, 1, {"he", "el", "ll", "lo"}, 0.5f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE ngram_matches(b, 'hello', 0.5)",
               columns, true, NGramAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_LevenshteinMatches_eq_AtAtTsLevenshtein) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddEditDistanceFilter(expected, 1, "test", 2, false);
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE levenshtein_matches(b, 'test', 2, false)", columns,
    true);
}

TEST_F(SearchFilterBuilderTest,
       test_LevenshteinMatches_WithPrefix_eq_AtAtTsLevenshtein) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddEditDistanceFilter(expected, 1, "roximate", 1,
                        /*with_transpositions=*/true,
                        /*max_terms=*/50, /*prefix=*/"app");
  AssertFilter(expected,
               "SELECT * FROM foo WHERE levenshtein_matches(b, 'roximate', 1, "
               "true, 'app')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_HasAllTokens_eq_AtAtTsAllTsTokenize) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  {
    AddTermsFilter<std::string_view>(
      expected, 1, {std::string_view{"foo"}, std::string_view{"bar"}}, 2);
  }
  AssertFilter(expected,
               "SELECT * FROM foo WHERE has_all_tokens(b, ['Foo', 'Bar'])",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_HasAnyToken_List_eq_AtAtTsAnyTsTokenize) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermsFilter<std::string_view>(
    expected, 1, {std::string_view{"foo"}, std::string_view{"bar"}});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE has_any_tokens(b, ['Foo', 'Bar'])",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest,
       test_HasAnyToken_ListWithMinMatch_eq_AtAtTsAnyTsTokenizeMinMatch) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  {
    AddTermsFilter<std::string_view>(
      expected, 1,
      {std::string_view{"foo"}, std::string_view{"bar"},
       std::string_view{"baz"}},
      2);
  }
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE has_any_tokens(b, ['Foo', 'Bar', 'Baz'], 2)",
    columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_HasAnyToken_Text_eq_AtAtBareString) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"foo"});
  AssertFilter(expected, "SELECT * FROM foo WHERE has_any_tokens(b, 'Foo')",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest,
       test_HasAnyToken_TextWithMinMatch_eq_AtAtTsAnyListValueTokenize) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  // 'foo bar' tokenises to two tokens through the segmentation
  // analyzer -- both must match (min_match=2).
  {
    AddTermsFilter<std::string_view>(
      expected, 1, {std::string_view{"foo"}, std::string_view{"bar"}}, 2);
  }
  AssertFilter(expected,
               "SELECT * FROM foo WHERE has_any_tokens(b, 'Foo Bar', 2)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_PhraseMatches_BoostCastWraps) {
  // Predicates return BOOLEAN, so the SQL `::boost(K)` cast composes
  // through the same machinery as direct `@@` results.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  AddPhraseFilter(expected, 1, {"quick", "brown", "fox"}).SetBoost(2.0f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE (phrase_matches(category, 'quick "
               "brown fox'))::boost(2.0)",
               columns, true, SegmentationAnalyzerProvider);
}

// ===========================================================================
// Predicate-sugar comprehensive coverage. Each block exercises a single
// predicate across argument shapes, boolean composition, negation, and
// boost. Cross-cutting tests at the end mix predicates and verify
// error paths.
// ===========================================================================

// ---------------------------------------------------------------------------
// phrase_matches
// ---------------------------------------------------------------------------

TEST_F(SearchFilterBuilderTest, test_PhraseMatches_SingleToken) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddPhraseFilter(expected, 1, {"foo"});
  AssertFilter(expected, "SELECT * FROM foo WHERE phrase_matches(b, 'foo')",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_PhraseMatches_MultipleGaps) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"quick"});
  phrase.mutable_options()->push_back<irs::ByTermOptions>(2, 2).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"brown"});
  phrase.mutable_options()->push_back<irs::ByTermOptions>(3, 3).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"fox"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE phrase_matches(category, 'quick', 1, "
               "'brown', 2, 'fox')",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_PhraseMatches_RangeGap) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"quick"});
  phrase.mutable_options()->push_back<irs::ByTermOptions>(2, 3).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"fox"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE phrase_matches(category, 'quick', "
               "ARRAY[1,2], 'fox')",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_PhraseMatches_AndedWithSelf) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  AddPhraseFilter(expected, 1, {"quick", "brown", "fox"});
  AddPhraseFilter(expected, 1, {"quick", "lazy", "fox"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE phrase_matches(category, 'quick brown fox') "
    "AND phrase_matches(category, 'quick lazy fox')",
    columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_PhraseMatches_OredWithSelf) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddPhraseFilter(or_filter, 1, {"quick", "brown", "fox"});
  AddPhraseFilter(or_filter, 1, {"quick", "lazy", "fox"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE phrase_matches(category, 'quick brown fox') "
    "OR phrase_matches(category, 'quick lazy fox')",
    columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_PhraseMatches_Negated) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto not_filter = AddNegation(expected);
  AddPhraseFilter(not_filter, 1, {"quick", "brown", "fox"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE NOT phrase_matches(category, 'quick brown fox')",
    columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_PhraseMatches_AndedWithNumericRange) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"},
    {.id = 2, .type = duckdb::LogicalType::INTEGER, .name = "n"}};
  irs::BooleanFilter expected{TestAccount()};
  AddPhraseFilter(expected, 1, {"quick", "brown", "fox"});
  AddRangeFilter<int32_t>(expected, 2, 10, true, std::nullopt, false);
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE phrase_matches(category, 'quick brown fox') "
    "AND n >= 10",
    columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_PhraseMatches_GapEndingError) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  // ts_phrase ends with a gap -- error message preserved through the
  // sugar rewrite (FromPredicate dispatches to FromTSQueryMatch which
  // dispatches to FromPhrase, where the validation lives).
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE phrase_matches(category, 'quick', 2)",
               columns, false, SegmentationAnalyzerProvider, "ts_phrase");
}

// ---------------------------------------------------------------------------
// ngram_matches
// ---------------------------------------------------------------------------

TEST_F(SearchFilterBuilderTest, test_NGramMatches_DefaultThreshold) {
  // Default threshold = 0.7 (matches AddNGramSimilarityFilter default).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddNGramSimilarityFilter(expected, 1, {"he", "el", "ll", "lo"});
  AssertFilter(expected, "SELECT * FROM foo WHERE ngram_matches(b, 'hello')",
               columns, true, NGramAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_NGramMatches_Negated) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto not_filter = AddNegation(expected);
  AddNGramSimilarityFilter(not_filter, 1, {"he", "el", "ll", "lo"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE NOT ngram_matches(b, 'hello')", columns,
               true, NGramAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_NGramMatches_AndedWithSelf) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddNGramSimilarityFilter(expected, 1, {"he", "el", "ll", "lo"});
  AddNGramSimilarityFilter(expected, 1, {"wo", "or", "rl", "ld"}, 0.5f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE ngram_matches(b, 'hello') AND "
               "ngram_matches(b, 'world', 0.5)",
               columns, true, NGramAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_NGramMatches_OredWithSelf) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddNGramSimilarityFilter(or_filter, 1, {"he", "el", "ll", "lo"}, 0.5f);
  AddNGramSimilarityFilter(or_filter, 1, {"wo", "or", "rl", "ld"}, 0.5f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE ngram_matches(b, 'hello', 0.5) OR "
               "ngram_matches(b, 'world', 0.5)",
               columns, true, NGramAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_NGramMatches_BoostCastWraps) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddNGramSimilarityFilter(expected, 1, {"he", "el", "ll", "lo"}, 0.5f)
    .SetBoost(3.5f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE (ngram_matches(b, 'hello', "
               "0.5))::boost(3.5)",
               columns, true, NGramAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_NGramMatches_NoFeaturesError) {
  // Default keyword analyzer lacks Pos+Freq features required for
  // ngram. Error surfaces through the sugar rewrite.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE ngram_matches(b, 'hello')", columns,
               false, IdentityAnalyzerProvider, "ts_ngram");
}

// ---------------------------------------------------------------------------
// levenshtein_matches
// ---------------------------------------------------------------------------

TEST_F(SearchFilterBuilderTest, test_LevenshteinMatches_3Arg) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddEditDistanceFilter(expected, 1, "test", 2);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE levenshtein_matches(b, 'test', 2)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_LevenshteinMatches_5Arg_EmptyPrefix) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddEditDistanceFilter(expected, 1, "test", 2, /*with_transpositions=*/false);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE levenshtein_matches(b, 'test', 2, "
               "false, '')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_LevenshteinMatches_Negated) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto not_filter = AddNegation(expected);
  AddEditDistanceFilter(not_filter, 1, "test", 2);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE NOT levenshtein_matches(b, 'test', 2)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_LevenshteinMatches_AndedWithSelf) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddEditDistanceFilter(expected, 1, "test", 1);
  AddEditDistanceFilter(expected, 1, "best", 1);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE levenshtein_matches(b, 'test', 1) AND "
               "levenshtein_matches(b, 'best', 1)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_LevenshteinMatches_OredWithSelf) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddEditDistanceFilter(or_filter, 1, "test", 1);
  AddEditDistanceFilter(or_filter, 1, "best", 1);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE levenshtein_matches(b, 'test', 1) OR "
               "levenshtein_matches(b, 'best', 1)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_LevenshteinMatches_BoostCastWraps) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddEditDistanceFilter(expected, 1, "test", 2).SetBoost(1.5f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE (levenshtein_matches(b, 'test', "
               "2))::boost(1.5)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_LevenshteinMatches_AndedWithRange) {
  // `n > 0 AND n < 100` produces two separate GranularRange filters at
  // the AND root (DuckDB doesn't fuse the bounds).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"},
    {.id = 2, .type = duckdb::LogicalType::INTEGER, .name = "n"}};
  irs::BooleanFilter expected{TestAccount()};
  AddEditDistanceFilter(expected, 1, "test", 2);
  AddRangeFilter<int32_t>(expected, 2, 0, false, std::nullopt, false);
  AddRangeFilter<int32_t>(expected, 2, std::nullopt, false, 100, false);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE levenshtein_matches(b, 'test', 2) "
               "AND n > 0 AND n < 100",
               columns, true);
}

// ---------------------------------------------------------------------------
// has_all_tokens
// ---------------------------------------------------------------------------

TEST_F(SearchFilterBuilderTest, test_HasAllTokens_SingleElementList) {
  // Single-element list with single-token element collapses to ByTerm
  // (FromTokenizeListInAnyAllOf single-token short-circuit).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"foo"});
  AssertFilter(expected, "SELECT * FROM foo WHERE has_all_tokens(b, ['Foo'])",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_HasAllTokens_MultiTokenElement) {
  // 'foo bar' tokenises to ['foo', 'bar'] under segmentation; combined
  // with 'baz' the flattened list is [foo, bar, baz] under min_match=3
  // (ALL_OF semantics).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  {
    AddTermsFilter<std::string_view>(
      expected, 1,
      {std::string_view{"foo"}, std::string_view{"bar"},
       std::string_view{"baz"}},
      3);
  }
  AssertFilter(expected,
               "SELECT * FROM foo WHERE has_all_tokens(b, ['Foo Bar', 'Baz'])",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_HasAllTokens_Negated) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto not_filter = AddNegation(expected);
  {
    AddTermsFilter<std::string_view>(
      not_filter, 1, {std::string_view{"foo"}, std::string_view{"bar"}}, 2);
  }
  AssertFilter(expected,
               "SELECT * FROM foo WHERE NOT has_all_tokens(b, ['Foo', 'Bar'])",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_HasAllTokens_AndedWithSelf) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  {
    AddTermsFilter<std::string_view>(
      expected, 1, {std::string_view{"foo"}, std::string_view{"bar"}}, 2);
  }
  {
    AddTermsFilter<std::string_view>(
      expected, 1, {std::string_view{"baz"}, std::string_view{"qux"}}, 2);
  }
  AssertFilter(expected,
               "SELECT * FROM foo WHERE has_all_tokens(b, ['Foo', 'Bar']) "
               "AND has_all_tokens(b, ['Baz', 'Qux'])",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_HasAllTokens_OredWithSelf) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  {
    AddTermsFilter<std::string_view>(
      or_filter, 1, {std::string_view{"foo"}, std::string_view{"bar"}}, 2);
  }
  {
    AddTermsFilter<std::string_view>(
      or_filter, 1, {std::string_view{"baz"}, std::string_view{"qux"}}, 2);
  }
  AssertFilter(expected,
               "SELECT * FROM foo WHERE has_all_tokens(b, ['Foo', 'Bar']) "
               "OR has_all_tokens(b, ['Baz', 'Qux'])",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_HasAllTokens_BoostCastWraps) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  {
    AddTermsFilter<std::string_view>(
      expected, 1, {std::string_view{"foo"}, std::string_view{"bar"}}, 2)
      .SetBoost(2.5f);
  }
  AssertFilter(expected,
               "SELECT * FROM foo WHERE (has_all_tokens(b, ['Foo', "
               "'Bar']))::boost(2.5)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_HasAllTokens_IdentityAnalyzer) {
  // With identity analyzer: each list element becomes one raw term.
  // 'Foo Bar' stays as a single ByTerm("Foo Bar") because the identity
  // analyzer does not split on whitespace -- but list path doesn't
  // accept analyzer override and uses ambient (identity here), so
  // each element is preserved verbatim with min_match = list size.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  {
    AddTermsFilter<std::string_view>(
      expected, 1, {std::string_view{"Foo"}, std::string_view{"Bar"}}, 2);
  }
  AssertFilter(expected,
               "SELECT * FROM foo WHERE has_all_tokens(b, ['Foo', 'Bar'])",
               columns, true, IdentityAnalyzerProvider);
}

// ---------------------------------------------------------------------------
// has_any_tokens
// ---------------------------------------------------------------------------

TEST_F(SearchFilterBuilderTest, test_HasAnyToken_List_MinMatch1Default) {
  // Default min_match for ts_any is 1 -- equivalent to no min_match arg.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermsFilter<std::string_view>(
    expected, 1, {std::string_view{"foo"}, std::string_view{"bar"}});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE has_any_tokens(b, ['Foo', 'Bar'], 1)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_HasAnyToken_List_MinMatchEqualsSize) {
  // min_match = list size -- behaves like has_all_tokens.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  {
    AddTermsFilter<std::string_view>(
      expected, 1, {std::string_view{"foo"}, std::string_view{"bar"}}, 2);
  }
  AssertFilter(expected,
               "SELECT * FROM foo WHERE has_any_tokens(b, ['Foo', 'Bar'], 2)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_HasAnyToken_Text_SingleToken) {
  // Single-token text via segmentation -> bare-string @@ produces a ByTerm.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{"foo"});
  AssertFilter(expected, "SELECT * FROM foo WHERE has_any_tokens(b, 'Foo')",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_HasAnyToken_Text_MultiToken) {
  // Multi-token text via segmentation -> bare-string @@ produces a term
  // set counted to one (disjunction semantics).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermsFilter<std::string_view>(
    expected, 1, {std::string_view{"foo"}, std::string_view{"bar"}});
  AssertFilter(expected, "SELECT * FROM foo WHERE has_any_tokens(b, 'Foo Bar')",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_HasAnyToken_Negated) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto not_filter = AddNegation(expected);
  AddTermsFilter<std::string_view>(
    not_filter, 1, {std::string_view{"foo"}, std::string_view{"bar"}});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE NOT has_any_tokens(b, ['Foo', 'Bar'])",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_HasAnyToken_AndedWithSelf) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermsFilter<std::string_view>(
    expected, 1, {std::string_view{"foo"}, std::string_view{"bar"}});
  AddTermsFilter<std::string_view>(
    expected, 1, {std::string_view{"baz"}, std::string_view{"qux"}});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE has_any_tokens(b, ['Foo', 'Bar']) AND "
               "has_any_tokens(b, ['Baz', 'Qux'])",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_HasAnyToken_OredWithSelf) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddTermsFilter<std::string_view>(
    or_filter, 1, {std::string_view{"foo"}, std::string_view{"bar"}});
  AddTermsFilter<std::string_view>(
    or_filter, 1, {std::string_view{"baz"}, std::string_view{"qux"}});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE has_any_tokens(b, ['Foo', 'Bar']) OR "
               "has_any_tokens(b, ['Baz', 'Qux'])",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_HasAnyToken_BoostCastWraps) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddTermsFilter<std::string_view>(
    expected, 1, {std::string_view{"foo"}, std::string_view{"bar"}})
    .SetBoost(0.5f);
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE (has_any_tokens(b, ['Foo', 'Bar']))::boost(0.5)",
    columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_HasAnyToken_TextWithMinMatch_BoostCast) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  {
    AddTermsFilter<std::string_view>(
      expected, 1, {std::string_view{"foo"}, std::string_view{"bar"}}, 2)
      .SetBoost(4.0f);
  }
  AssertFilter(expected,
               "SELECT * FROM foo WHERE (has_any_tokens(b, 'Foo Bar', "
               "2))::boost(4.0)",
               columns, true, SegmentationAnalyzerProvider);
}

// ---------------------------------------------------------------------------
// Cross-cutting: mixed predicates, complex composition, error paths
// ---------------------------------------------------------------------------

TEST_F(SearchFilterBuilderTest, test_PredicateMix_PhraseAndLevenshtein) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  AddPhraseFilter(expected, 1, {"quick", "brown"});
  AddEditDistanceFilter(expected, 1, "test", 2);
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE phrase_matches(category, 'quick brown') AND "
    "levenshtein_matches(category, 'test', 2)",
    columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_PredicateMix_OrOfDifferentPredicates) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddPhraseFilter(or_filter, 1, {"quick", "brown"});
  AddTermsFilter<std::string_view>(
    or_filter, 1, {std::string_view{"foo"}, std::string_view{"bar"}});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE phrase_matches(category, 'quick brown') OR "
    "has_any_tokens(category, ['Foo', 'Bar'])",
    columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_PredicateMix_NotOfAnd) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddPhraseFilter(AddNegation(AddConjunction(or_filter)), 1,
                  {"quick", "brown"});
  AddPhraseFilter(AddNegation(AddConjunction(or_filter)), 1, {"red", "fox"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE NOT (phrase_matches(category, 'quick brown') "
    "AND phrase_matches(category, 'red fox'))",
    columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_PredicateMix_AndOfThree) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  AddPhraseFilter(expected, 1, {"quick", "brown"});
  AddEditDistanceFilter(expected, 1, "test", 2);
  AddTermsFilter<std::string_view>(
    expected, 1, {std::string_view{"foo"}, std::string_view{"bar"}});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE phrase_matches(category, 'quick brown') AND "
    "levenshtein_matches(category, 'test', 2) AND "
    "has_any_tokens(category, ['Foo', 'Bar'])",
    columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_Predicate_NonColumnFirstArg) {
  // First arg is a constant, not a column ref -- the @@ handler rejects
  // it via "@@ requires a column reference on one side".
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE phrase_matches('not a column', 'foo')",
               columns, false, SegmentationAnalyzerProvider, "@@");
}

// ===========================================================================
// DuckDB built-in claims (contains / starts_with / ^@ / ends_with /
// suffix / regexp_matches / regexp_like). All require a keyword-
// analyzed column; lower to `col @@ ts_*(...)`. Each asserts the
// produced filter equals what `col @@ ts_*` would build directly.
// ===========================================================================

// ---------------------------------------------------------------------------
// contains
// ---------------------------------------------------------------------------

TEST_F(SearchFilterBuilderTest, test_Contains_eq_AtAtTsLikeWrapped) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddLikeFilter(expected, 1, "%foo%");
  AssertFilter(expected, "SELECT * FROM foo WHERE contains(b, 'foo')", columns,
               true);
}

TEST_F(SearchFilterBuilderTest, test_Contains_EscapesSpecialChars) {
  // '50%' should become LIKE '%50\%%' so the user-literal `%` is
  // matched, not interpreted as a wildcard.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddLikeFilter(expected, 1, "%50\\%%");
  AssertFilter(expected, "SELECT * FROM foo WHERE contains(b, '50%')", columns,
               true);
}

TEST_F(SearchFilterBuilderTest, test_Contains_AndedWithSelf) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddLikeFilter(expected, 1, "%foo%");
  AddLikeFilter(expected, 1, "%bar%");
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE contains(b, 'foo') AND contains(b, 'bar')",
    columns, true);
}

TEST_F(SearchFilterBuilderTest, test_Contains_OredWithSelf) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddLikeFilter(or_filter, 1, "%foo%");
  AddLikeFilter(or_filter, 1, "%bar%");
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE contains(b, 'foo') OR contains(b, 'bar')", columns,
    true);
}

TEST_F(SearchFilterBuilderTest, test_Contains_Negated) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto not_filter = AddNegation(expected);
  AddLikeFilter(not_filter, 1, "%foo%");
  AssertFilter(expected, "SELECT * FROM foo WHERE NOT contains(b, 'foo')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_Contains_BoostCastWraps) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddLikeFilter(expected, 1, "%foo%").SetBoost(2.0f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE (contains(b, 'foo'))::boost(2.0)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_Contains_DeclinesNonKeywordAnalyzer) {
  // Non-keyword analyzer -> claim silently declines so DuckDB evaluates
  // the predicate per row.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE contains(b, 'foo')", columns, false,
               SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_Contains_DeclinesListShape) {
  // contains([1,2,3]::INT[], 2) -- LIST shape; our claim declines.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected,
               "SELECT * FROM foo WHERE contains([1, 2, 3]::INT[], 2)", columns,
               false);
}

TEST_F(SearchFilterBuilderTest, test_Contains_DeclinesNonConstant) {
  // contains(b, b) -- pattern is a column ref, not constant; declines.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE contains(b, b)", columns, false);
}

// ---------------------------------------------------------------------------
// starts_with / ^@
// ---------------------------------------------------------------------------

TEST_F(SearchFilterBuilderTest, test_StartsWith_eq_AtAtTsStartsWith) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddPrefixFilter(expected, 1, "foo");
  AssertFilter(expected, "SELECT * FROM foo WHERE starts_with(b, 'foo')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_StartsWith_OperatorAlias) {
  // `b ^@ 'foo'` lowers to the same function as `starts_with`.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddPrefixFilter(expected, 1, "foo");
  AssertFilter(expected, "SELECT * FROM foo WHERE b ^@ 'foo'", columns, true);
}

TEST_F(SearchFilterBuilderTest, test_StartsWith_AndedWithSelf) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddPrefixFilter(expected, 1, "foo");
  AddPrefixFilter(expected, 1, "ba");
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE starts_with(b, 'foo') AND starts_with(b, 'ba')",
    columns, true);
}

TEST_F(SearchFilterBuilderTest, test_StartsWith_Negated) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto not_filter = AddNegation(expected);
  AddPrefixFilter(not_filter, 1, "foo");
  AssertFilter(expected, "SELECT * FROM foo WHERE NOT starts_with(b, 'foo')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_StartsWith_BoostCastWraps) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddPrefixFilter(expected, 1, "foo").SetBoost(3.0f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE (starts_with(b, 'foo'))::boost(3.0)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_StartsWith_DeclinesNonKeywordAnalyzer) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE starts_with(b, 'foo')", columns, false,
               SegmentationAnalyzerProvider);
}

// ---------------------------------------------------------------------------
// ends_with / suffix
// ---------------------------------------------------------------------------

TEST_F(SearchFilterBuilderTest, test_EndsWith_eq_AtAtTsLikeAnchored) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddLikeFilter(expected, 1, "%foo");
  AssertFilter(expected, "SELECT * FROM foo WHERE ends_with(b, 'foo')", columns,
               true);
}

TEST_F(SearchFilterBuilderTest, test_EndsWith_AliasSuffix) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddLikeFilter(expected, 1, "%foo");
  AssertFilter(expected, "SELECT * FROM foo WHERE suffix(b, 'foo')", columns,
               true);
}

TEST_F(SearchFilterBuilderTest, test_EndsWith_EscapesSpecialChars) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddLikeFilter(expected, 1, "%a\\_b");
  AssertFilter(expected, "SELECT * FROM foo WHERE ends_with(b, 'a_b')", columns,
               true);
}

TEST_F(SearchFilterBuilderTest, test_EndsWith_Negated) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto not_filter = AddNegation(expected);
  AddLikeFilter(not_filter, 1, "%foo");
  AssertFilter(expected, "SELECT * FROM foo WHERE NOT ends_with(b, 'foo')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_EndsWith_DeclinesNonKeywordAnalyzer) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE ends_with(b, 'foo')", columns, false,
               SegmentationAnalyzerProvider);
}

// ---------------------------------------------------------------------------
// regexp_matches / regexp_like
// ---------------------------------------------------------------------------

// DuckDB's regex_range_filter optimizer rewrites simple regex patterns
// (like `^foo`, `bar$`) into starts_with / LIKE before our claim sees
// them. Use patterns with character classes / quantifiers that survive
// the optimizer so we test the real ts_regexp claim path.
TEST_F(SearchFilterBuilderTest, test_RegexpMatches_eq_AtAtTsRegexp) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRegexpFilter(expected, 1, "(?s:.*)(?:[a-z]+[0-9]+)(?s:.*)");
  AssertFilter(expected,
               "SELECT * FROM foo WHERE regexp_matches(b, '[a-z]+[0-9]+')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_RegexpMatches_AliasRegexpLike) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRegexpFilter(expected, 1, "(?s:.*)(?:[a-z]+[0-9]+)(?s:.*)");
  AssertFilter(expected,
               "SELECT * FROM foo WHERE regexp_like(b, '[a-z]+[0-9]+')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_RegexpMatches_AndedWithSelf) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRegexpFilter(expected, 1, "(?s:.*)(?:[a-z]+)(?s:.*)");
  AddRegexpFilter(expected, 1, "(?s:.*)(?:[0-9]+)(?s:.*)");
  AssertFilter(expected,
               "SELECT * FROM foo WHERE regexp_matches(b, '[a-z]+') AND "
               "regexp_matches(b, '[0-9]+')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_RegexpMatches_Negated) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto not_filter = AddNegation(expected);
  AddRegexpFilter(not_filter, 1, "(?s:.*)(?:[a-z]+[0-9]+)(?s:.*)");
  AssertFilter(expected,
               "SELECT * FROM foo WHERE NOT regexp_matches(b, '[a-z]+[0-9]+')",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_RegexpMatches_BoostCastWraps) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddRegexpFilter(expected, 1, "(?s:.*)(?:[a-z]+[0-9]+)(?s:.*)").SetBoost(1.5f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE (regexp_matches(b, "
               "'[a-z]+[0-9]+'))::boost(1.5)",
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_RegexpMatches_TextAnchorsSkipTheirSide) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  const std::pair<std::string_view, std::string_view> cases[] = {
    {"^[a-z]+[0-9]+$", "^[a-z]+[0-9]+$"},
    {"^[a-z]+", "(?:^[a-z]+)(?s:.*)"},
    {"[0-9]+$", "(?s:.*)(?:[0-9]+$)"},
    {"\\A[a-z]+", "(?:\\A[a-z]+)(?s:.*)"},
    {"(^[a-z])[0-9]+\\z", "(^[a-z])[0-9]+\\z"},
    {"[a-z]([0-9]+$)", "(?s:.*)(?:[a-z]([0-9]+$))"},
    {"(?m)^[a-z]+", "(?s:.*)(?:(?m)^[a-z]+)(?s:.*)"},
    {"^[a-z]|[0-9]+", "(?s:.*)(?:^[a-z]|[0-9]+)(?s:.*)"},
  };
  for (const auto& [regex, pushed] : cases) {
    irs::BooleanFilter expected{TestAccount()};
    AddRegexpFilter(expected, 1, pushed);
    AssertFilter(
      expected,
      absl::StrCat("SELECT * FROM foo WHERE regexp_matches(b, '", regex, "')"),
      columns, true);
  }
}

TEST_F(SearchFilterBuilderTest, test_RegexpMatches_ThreeArgCaseOptions) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  const std::pair<std::string_view, std::string_view> cases[] = {
    {"i", "(?s:.*)(?:(?i)[a-z]+)(?s:.*)"},  {"c", "(?s:.*)(?:[a-z]+)(?s:.*)"},
    {"ci", "(?s:.*)(?:(?i)[a-z]+)(?s:.*)"}, {"ic", "(?s:.*)(?:[a-z]+)(?s:.*)"},
    {"mi", "(?s:.*)(?:(?i)[a-z]+)(?s:.*)"},
  };
  for (const auto& [options, pattern] : cases) {
    irs::BooleanFilter expected{TestAccount()};
    AddRegexpFilter(expected, 1, pattern);
    AssertFilter(expected,
                 absl::StrCat("SELECT * FROM foo WHERE regexp_matches(b, "
                              "'[a-z]+', '",
                              options, "')"),
                 columns, true);
  }
}

TEST_F(SearchFilterBuilderTest, test_RegexpMatches_DeclinesOtherOptions) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  for (const std::string_view sql : {
         "SELECT * FROM foo WHERE regexp_matches(b, '[a-z]+', 's')",
         "SELECT * FROM foo WHERE regexp_matches(b, '[a-z]+', 'il')",
       }) {
    AssertFilter(irs::BooleanFilter{TestAccount()}, sql, columns, false);
  }
}

TEST_F(SearchFilterBuilderTest, test_RegexpMatches_DeclinesNonKeywordAnalyzer) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  AssertFilter(irs::BooleanFilter{TestAccount()},
               "SELECT * FROM foo WHERE regexp_matches(b, '[a-z]+[0-9]+')",
               columns, false, SegmentationAnalyzerProvider);
}

// ---------------------------------------------------------------------------
// Cross-cutting: mixing built-ins with each other and with sugar
// ---------------------------------------------------------------------------

TEST_F(SearchFilterBuilderTest, test_BuiltinMix_ContainsAndStartsWith) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddLikeFilter(expected, 1, "%bar%");
  AddPrefixFilter(expected, 1, "foo");
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE contains(b, 'bar') AND starts_with(b, 'foo')",
    columns, true);
}

TEST_F(SearchFilterBuilderTest, test_BuiltinMix_OrEndsWithRegexp) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddLikeFilter(or_filter, 1, "%bar");
  AddRegexpFilter(or_filter, 1, "(?s:.*)(?:[a-z]+[0-9]+)(?s:.*)");
  AssertFilter(expected,
               "SELECT * FROM foo WHERE ends_with(b, 'bar') OR "
               "regexp_matches(b, '[a-z]+[0-9]+')",
               columns, true);
}

// ===========================================================================
// ts_phrase `slop := N` argument
// ===========================================================================

TEST_F(SearchFilterBuilderTest, test_SloppyPhraseSimple) {
  // ts_phrase('quick brown fox', slop := 2) -- 3 tokens chained with the
  // ambient analyzer, slop budget = 2.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  AddSloppyPhraseFilter(expected, 1, {"quick", "brown", "fox"}, 2);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('quick brown fox', slop := 2)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SloppyPhraseZeroSlop) {
  // slop=0 must fall through to the exact phrase path: the produced
  // filter should be byte-for-byte identical to ts_phrase('...') --
  // i.e. NO set_slop call on the options.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  AddPhraseFilter(expected, 1, {"quick", "brown", "fox"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('quick brown fox', slop := 0)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SloppyPhraseWithExactGap) {
  // ts_phrase('a', 1, 'b', slop := 2) -- slop=2 budget with an
  // expected position offset of 2 between 'a' and 'b' (gap=1 means
  // one word between). offs_min == offs_max for exact gaps, so this
  // does not trip the interval-gap rejection.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"a"});
  // gap=1 -> offs_min=offs_max=2 (1+1, ParsePhraseGap +1 rule)
  phrase.mutable_options()->push_back<irs::ByTermOptions>(2, 2).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"b"});
  phrase.mutable_options()->set_slop(2);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('a', 1, 'b', slop := 2)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SloppyPhraseRejectsIntervalGap) {
  // ts_phrase('a', ARRAY[1, 3], 'b', slop := 2) -- slop budget + interval
  // gap is rejected at filter-build time. The phrase_query.cpp SDB_ENSURE
  // forbids the combination at execution time; we surface the rejection
  // earlier with a specific message.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};  // unused on the negative path
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('a', ARRAY[1, 3], 'b', slop := 2)",
               columns, false, SegmentationAnalyzerProvider,
               "incompatible with interval gaps");
}

TEST_F(SearchFilterBuilderTest, test_SloppyPhraseRejectsNegativeSlop) {
  // slop must be >= 0. -1 is a bind-time error.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};  // unused on the negative path
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('quick brown fox', slop := -1)",
               columns, false, SegmentationAnalyzerProvider,
               "slop must be >= 0");
}

TEST_F(SearchFilterBuilderTest, test_SloppyPhraseSingleToken) {
  // Single-token phrase: ts_phrase('foo', slop := 5) -- one term + slop.
  // Exercises the first-text-pattern path with only one token emitted.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  AddSloppyPhraseFilter(expected, 1, {"foo"}, 5);
  AssertFilter(
    expected, "SELECT * FROM foo WHERE category @@ ts_phrase('foo', slop := 5)",
    columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SloppyPhraseMultipleExactGaps) {
  // ts_phrase('a', 1, 'b', 2, 'c', slop := 2) -- two exact gaps in one
  // phrase. Verifies that gap parsing handles more than a single
  // text/gap/text triplet.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"a"});
  // gap=1 -> offs_min=offs_max=2 (ParsePhraseGap +1 rule)
  phrase.mutable_options()->push_back<irs::ByTermOptions>(2, 2).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"b"});
  // gap=2 -> offs_min=offs_max=3
  phrase.mutable_options()->push_back<irs::ByTermOptions>(3, 3).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"c"});
  phrase.mutable_options()->set_slop(2);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('a', 1, 'b', 2, 'c', slop := 2)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SloppyPhraseGapInMultiToken) {
  // The gap applies only to the first token of the second chunk
  // ('c'); 'd' stays adjacent. Catches regressions in
  // pending_gap.reset() placement.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  // First chunk 'a b': two adjacent terms.
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"a"});
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"b"});
  // gap=1 -> 'c' lands at offs_min=offs_max=2.
  phrase.mutable_options()->push_back<irs::ByTermOptions>(2, 2).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"c"});
  // 'd' is adjacent to 'c': default offs (implicit 1/1).
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"d"});
  phrase.mutable_options()->set_slop(2);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('a b', 1, 'c d', slop := 2)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SloppyPhraseNegated) {
  // WHERE NOT (col @@ ts_phrase(..., slop := N)) -- exercise the Negate
  // path. Mirror the existing test_NotLike structure: expected is an
  // AND containing a Not containing the ByPhrase.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto not_filter = AddNegation(expected);
  AddSloppyPhraseFilter(not_filter, 1, {"foo", "bar"}, 2);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE NOT (category @@ "
               "ts_phrase('foo bar', slop := 2))",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SloppyPhraseTrailingGap) {
  // ts_phrase('a', 1, slop := 2) -- last arg is a gap with no text after.
  // Must be rejected with the "ends with a gap" message.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};  // unused on the negative path
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('a', 1, slop := 2)",
               columns, false, SegmentationAnalyzerProvider, "ends with a gap");
}

TEST_F(SearchFilterBuilderTest, test_SloppyPhraseConsecutiveGaps) {
  // ts_phrase('a', 1, 2, 'b', slop := 2) -- two gap args in a row
  // (the slop arg at index 1 is skipped, so children [2] = 1 and
  // [3] = 2 are both gaps with no text between). Must be rejected
  // with the "consecutive gaps" message.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};  // unused on the negative path
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('a', 1, 2, 'b', slop := 2)",
               columns, false, SegmentationAnalyzerProvider,
               "consecutive gaps");
}

TEST_F(SearchFilterBuilderTest, test_SloppyPhraseGapZero) {
  // gap=0 -> offs_min=offs_max=1 (ParsePhraseGap +1 rule), which is the
  // same as the default push_back() output. ts_phrase('a', 0, 'b',
  // slop := 2) is therefore equivalent to ts_phrase('a b', slop := 2).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  AddSloppyPhraseFilter(expected, 1, {"a", "b"}, 2);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('a', 0, 'b', slop := 2)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SloppyPhraseGapNegative) {
  // gap=-1 is rejected by ParsePhraseGap with "gap must be >= 0".
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};  // unused on the negative path
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('a', -1, 'b', slop := 2)",
               columns, false, SegmentationAnalyzerProvider,
               "gap must be >= 0");
}

TEST_F(SearchFilterBuilderTest, test_SloppyPhraseGapHuge) {
  // Large gap values are passed through unchanged. 1000000 fits in
  // PosAttr::value_t (uint32_t); the filter builder produces
  // offs_min=offs_max=1000001 with no clamping.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"a"});
  phrase.mutable_options()
    ->push_back<irs::ByTermOptions>(1000001, 1000001)
    .term = irs::ViewCast<irs::byte_type>(std::string_view{"b"});
  phrase.mutable_options()->set_slop(2);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('a', 1000000, 'b', slop := 2)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SloppyPhraseEmptyPhrase) {
  // Empty text -> 0 tokens after analysis -> "produced no searchable
  // terms".
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};  // unused on the negative path
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ ts_phrase('', slop := 2)",
               columns, false, SegmentationAnalyzerProvider,
               "produced no searchable terms");
}

TEST_F(SearchFilterBuilderTest, test_SloppyPhraseSlopMax) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  AddSloppyPhraseFilter(expected, 1, {"a", "b"}, 65535);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('a b', slop := 65535)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SloppyPhraseInAnd) {
  // Sloppy phrase composed with a plain comparison via AND.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"},
    {.id = 2, .type = duckdb::LogicalType::INTEGER, .name = "price"}};
  irs::BooleanFilter expected{TestAccount()};
  AddSloppyPhraseFilter(expected, 1, {"quick", "brown", "fox"}, 2);
  AddRangeFilter<int32_t>(expected, 2, 10, false, std::nullopt, false);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('quick brown fox', slop := 2) AND price > 10",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SloppyPhraseInOr) {
  // Sloppy phrase composed with an exact phrase via OR.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddSloppyPhraseFilter(or_filter, 1, {"quick", "brown", "fox"}, 2);
  AddPhraseFilter(or_filter, 1, {"quick", "lazy", "fox"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('quick brown fox', slop := 2) OR category @@ "
               "ts_phrase('quick lazy fox')",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TwoSloppyPhrasesInAnd) {
  // Two sloppy phrases in one WHERE, each with its own slop
  // value. Catches accidental shared state in FromSloppyPhrase.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  AddSloppyPhraseFilter(expected, 1, {"quick", "brown", "fox"}, 2);
  AddSloppyPhraseFilter(expected, 1, {"quick", "lazy", "fox"}, 5);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('quick brown fox', slop := 2) AND category @@ "
               "ts_phrase('quick lazy fox', slop := 5)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SloppyPhraseOnNonStringField) {
  // Non-VARCHAR field is rejected with "field is not VARCHAR".
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::INTEGER, .name = "price"}};
  irs::BooleanFilter expected{TestAccount()};  // unused on the negative path
  AssertFilter(expected,
               "SELECT * FROM foo WHERE price @@ "
               "ts_phrase('quick brown fox', slop := 2)",
               columns, false, SegmentationAnalyzerProvider,
               "field is not VARCHAR");
}

TEST_F(SearchFilterBuilderTest, test_SloppyPhraseOnNonAnalyzedField) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};  // unused on the negative path
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('quick brown fox', slop := 2)",
               columns, false,
               SegmentationAnalyzerProviderBase<irs::IndexFeatures::Freq>,
               "needs the column's text in the index");
}

TEST_F(SearchFilterBuilderTest, test_SloppyPhraseMultipleChunksMultipleGaps) {
  // ts_phrase('a b', 1, 'c d', 2, 'e f', slop := 2) -- chain of multi-
  // token chunks with gaps between them. Verifies that pending_gap
  // resets correctly across multiple chunk transitions in one phrase.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  // 'a b': two adjacent terms.
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"a"});
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"b"});
  // gap=1 -> 'c' at offs=2/2, 'd' adjacent.
  phrase.mutable_options()->push_back<irs::ByTermOptions>(2, 2).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"c"});
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"d"});
  // gap=2 -> 'e' at offs=3/3, 'f' adjacent.
  phrase.mutable_options()->push_back<irs::ByTermOptions>(3, 3).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"e"});
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"f"});
  phrase.mutable_options()->set_slop(2);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('a b', 1, 'c d', 2, 'e f', slop := 2)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SloppyPhraseSlopTooLarge) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};  // unused on the negative path
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('a b', slop := 5000000000)",
               columns, false, SegmentationAnalyzerProvider, "slop too large");
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('a b', slop := 65536)",
               columns, false, SegmentationAnalyzerProvider, "slop too large");
}

TEST_F(SearchFilterBuilderTest, test_MinMatchRewrittenOrRejected) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"},
    {.id = 2, .type = duckdb::LogicalType::INTEGER, .name = "price"}};
  _mutate_filter = [](duckdb::Expression& root) {
    const auto record = [](this auto& self, duckdb::Expression& expr) -> void {
      duckdb::ExpressionIterator::EnumerateChildren(
        expr, [&](duckdb::Expression& child) { self(child); });
      sdb::connector::RecordWrittenMinMatchBranches(expr);
    };
    record(root);
    const auto drop_branch = [](this auto& self,
                                duckdb::Expression& expr) -> bool {
      if (expr.GetExpressionType() == duckdb::ExpressionType::CONJUNCTION_OR) {
        expr.Cast<duckdb::BoundConjunctionExpression>()
          .GetChildrenMutable()
          .pop_back();
        return true;
      }
      bool dropped = false;
      duckdb::ExpressionIterator::EnumerateChildren(
        expr,
        [&](duckdb::Expression& child) { dropped = dropped || self(child); });
      return dropped;
    };
    ASSERT_TRUE(drop_branch(root));
  };
  irs::BooleanFilter expected{TestAccount()};
  AssertFilter(expected,
               "SELECT * FROM foo WHERE (category @@ 'a' OR category @@ 'b' "
               "OR price > 1)::min_match(2)",
               columns, false, SegmentationAnalyzerProvider,
               "rewritten before the index claimed it (3 branches written, 2 "
               "seen)");
}

TEST_F(SearchFilterBuilderTest, test_SloppyPhraseNonConstantSlop) {
  // Slop must be a constant: a column-dependent expression is rejected
  // by GetIntArg.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};  // unused on the negative path
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('a b', slop := LENGTH(category))",
               columns, false, SegmentationAnalyzerProvider,
               "must be a non-null INTEGER");
}

TEST_F(SearchFilterBuilderTest, test_SloppyPhraseGapFractionalRejected) {
  // Gaps of the sloppy form go through the same parser: fractional
  // values error instead of silently rounding.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};  // unused on the negative path
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('quick', 1.5, 'fox', slop := 0)",
               columns, false, SegmentationAnalyzerProvider,
               "ts_phrase gap must be a non-null non-negative integer");
}

TEST_F(SearchFilterBuilderTest, test_SloppyPhraseIntervalGapZeroSlop) {
  // slop=0 falls through to the exact path, so interval gaps are
  // allowed -- byte-for-byte a ts_phrase with the same interval.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"a"});
  // interval [1, 3] -> offs_min=2, offs_max=4 (ParsePhraseGap +1 rule)
  phrase.mutable_options()->push_back<irs::ByTermOptions>(2, 4).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"b"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('a', ARRAY[1, 3], 'b', slop := 0)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SloppyPhraseSingleTokenFreqOnly) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  AddSloppyPhraseFilter(expected, 1, {"foo"}, 5);
  AssertFilter(
    expected, "SELECT * FROM foo WHERE category @@ ts_phrase('foo', slop := 5)",
    columns, true, SegmentationAnalyzerProviderBase<irs::IndexFeatures::Freq>);
}

// ===========================================================================
// ::slop(N) modifier -- composable phrase-slop cast, parallel to
// ::tokenize / ::boost. Distinct from the `slop := N` argument:
// both must produce an identical ByPhraseOptions{slop, offs}.
// ===========================================================================

TEST_F(SearchFilterBuilderTest, test_SlopModifierSimple) {
  // ts_phrase('quick brown fox')::slop(2) -- core happy path. Must match
  // AddSloppyPhraseFilter (the `slop := N` argument form's expected).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  AddSloppyPhraseFilter(expected, 1, {"quick", "brown", "fox"}, 2);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('quick brown fox')::slop(2)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SlopModifierEquivalentToFunction) {
  // ts_phrase('q b f')::slop(2) and ts_phrase('q b f', slop := 2) build
  // the byte-identical filter. Both use AddSloppyPhraseFilter as the
  // single expected; this asserts the two surfaces converge.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  {
    irs::BooleanFilter expected{TestAccount()};
    AddSloppyPhraseFilter(expected, 1, {"quick", "brown", "fox"}, 2);
    AssertFilter(expected,
                 "SELECT * FROM foo WHERE category @@ "
                 "ts_phrase('quick brown fox')::slop(2)",
                 columns, true, SegmentationAnalyzerProvider);
  }
  {
    irs::BooleanFilter expected{TestAccount()};
    AddSloppyPhraseFilter(expected, 1, {"quick", "brown", "fox"}, 2);
    AssertFilter(expected,
                 "SELECT * FROM foo WHERE category @@ "
                 "ts_phrase('quick brown fox', slop := 2)",
                 columns, true, SegmentationAnalyzerProvider);
  }
}

TEST_F(SearchFilterBuilderTest, test_SlopModifierZero) {
  // ::slop(0) -- no set_slop call: byte-for-byte a plain ts_phrase.
  // AddSloppyPhraseFilter with slop=0 skips set_slop, so it equals
  // AddPhraseFilter.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  AddPhraseFilter(expected, 1, {"quick", "brown", "fox"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('quick brown fox')::slop(0)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SlopModifierWithExactGap) {
  // ts_phrase('a', 1, 'b')::slop(2) -- exact gap (offs_min==offs_max)
  // is compatible with slop. gap=1 -> offs 2/2 (ParsePhraseGap +1).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"a"});
  phrase.mutable_options()->push_back<irs::ByTermOptions>(2, 2).term =
    irs::ViewCast<irs::byte_type>(std::string_view{"b"});
  phrase.mutable_options()->set_slop(2);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('a', 1, 'b')::slop(2)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SlopModifierThenTokenize) {
  // ts_phrase('quick fox')::slop(2)::tokenize('keyword') -- inner
  // tokenize forces raw-bytes single-term phrase; slop budget = 2.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"quick fox"});
  phrase.mutable_options()->set_slop(2);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "ts_phrase('quick fox')::slop(2)::tokenize('keyword')",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SlopModifierTokenizeThenSlop) {
  // Symmetric ordering: ::tokenize('keyword')::slop(2). Both effects
  // apply regardless of cast order.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"quick fox"});
  phrase.mutable_options()->set_slop(2);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "ts_phrase('quick fox')::tokenize('keyword')::slop(2)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SlopModifierThenBoost) {
  // ts_phrase('quick brown fox')::slop(2)::boost(3.0) -- slop on the
  // options, boost on the phrase filter node.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  AddSloppyPhraseFilter(expected, 1, {"quick", "brown", "fox"}, 2)
    .SetBoost(3.0f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('quick brown fox')::slop(2)::boost(3.0)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SlopModifierBoostThenSlop) {
  // Symmetric: ::boost(3.0)::slop(2).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  AddSloppyPhraseFilter(expected, 1, {"quick", "brown", "fox"}, 2)
    .SetBoost(3.0f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('quick brown fox')::boost(3.0)::slop(2)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SlopModifierThenTokenizeThenBoost) {
  // Full three-modifier chain: ::slop(2)::tokenize('keyword')::boost(3.0).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto& phrase = AddChild<irs::ByPhrase>(expected);
  *phrase.mutable_field_id() = ExpectedFieldId(1);
  phrase.SetBoost(3.0f);
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term =
    irs::ViewCast<irs::byte_type>(std::string_view{"quick fox"});
  phrase.mutable_options()->set_slop(2);
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ "
    "ts_phrase('quick fox')::slop(2)::tokenize('keyword')::boost(3.0)",
    columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SlopModifierOnBareStringRejected) {
  // 'foo'::TSQUERY::slop(2): the string cast folds to a TSQUERY value,
  // the slop cast throws at runtime so it survives to the walker, and
  // the budget lands on a term leaf. Rejected -- a single literal has
  // no term pairs to reorder.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};  // unused on the negative path
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ 'foo'::TSQUERY::slop(2)",
               columns, false, SegmentationAnalyzerProvider,
               "only valid on a phrase");
}

TEST_F(SearchFilterBuilderTest, test_SlopModifierOnLikeRejected) {
  // ts_like('foo%')::slop(2) -- non-phrase constructor, rejected.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};  // unused on the negative path
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ ts_like('foo%')::slop(2)", columns,
               false, SegmentationAnalyzerProvider, "only valid on a phrase");
}

TEST_F(SearchFilterBuilderTest, test_SlopModifierWithSlopArgRejected) {
  // ts_phrase('a b', slop := 2)::slop(3) -- two budgets collide;
  // rejected instead of silently picking one.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};  // unused on the negative path
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('a b', slop := 2)::slop(3)",
               columns, false, SegmentationAnalyzerProvider, "more than once");
}

TEST_F(SearchFilterBuilderTest, test_SlopModifierDoubleRejected) {
  // ::slop(2)::slop(3) -- specifying slop twice is rejected.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};  // unused on the negative path
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('a b')::slop(2)::slop(3)",
               columns, false, SegmentationAnalyzerProvider, "more than once");
}

TEST_F(SearchFilterBuilderTest, test_SlopModifierIntervalGapRejected) {
  // ts_phrase('a', ARRAY[1, 3], 'b')::slop(2) -- interval gap +
  // slop is rejected (mirrors the `slop := N` argument rule).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};  // unused on the negative path
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('a', ARRAY[1, 3], 'b')::slop(2)",
               columns, false, SegmentationAnalyzerProvider,
               "incompatible with interval gaps");
}

TEST_F(SearchFilterBuilderTest, test_SlopModifierNegativeRejected) {
  // ::slop(-1) -- rejected by the bind callback ("budget must be >= 0").
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};  // unused on the negative path
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('a b')::slop(-1)",
               columns, false, SegmentationAnalyzerProvider, "budget must be");
}

TEST_F(SearchFilterBuilderTest, test_SlopModifierNegated) {
  // WHERE NOT (... ::slop(2)) -- Negate path with the modifier.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto not_filter = AddNegation(expected);
  AddSloppyPhraseFilter(not_filter, 1, {"foo", "bar"}, 2);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE NOT (category @@ "
               "ts_phrase('foo bar')::slop(2))",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SlopModifierOnPhraseToTsquery) {
  // phraseto_tsquery('...')::slop(2) -- the second op that consumes
  // ctx.slop (dispatch admits Phrase and PhraseToTsquery). Must build
  // the same filter as ts_phrase('...')::slop(2).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  AddSloppyPhraseFilter(expected, 1, {"quick", "brown", "fox"}, 2);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "phraseto_tsquery('quick brown fox')::slop(2)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SlopModifierPhraseToTsqueryEquivalence) {
  // phraseto_tsquery('...')::slop(2) and ts_phrase('...', slop := 2)
  // build the identical filter (same expected helper).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  {
    irs::BooleanFilter expected{TestAccount()};
    AddSloppyPhraseFilter(expected, 1, {"quick", "brown", "fox"}, 2);
    AssertFilter(expected,
                 "SELECT * FROM foo WHERE category @@ "
                 "phraseto_tsquery('quick brown fox')::slop(2)",
                 columns, true, SegmentationAnalyzerProvider);
  }
  {
    irs::BooleanFilter expected{TestAccount()};
    AddSloppyPhraseFilter(expected, 1, {"quick", "brown", "fox"}, 2);
    AssertFilter(expected,
                 "SELECT * FROM foo WHERE category @@ "
                 "ts_phrase('quick brown fox', slop := 2)",
                 columns, true, SegmentationAnalyzerProvider);
  }
}

TEST_F(SearchFilterBuilderTest, test_SlopModifierOnPhraseSeqRejected) {
  // (a ## b)::slop(2) - `##` builds a phrase but does not consume
  // ctx.slop; rejected to avoid silently dropping the budget (pins the
  // BuildTSQuery dispatch comment).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};  // unused on the negative path
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "('a'::TSQUERY ## 2 ## 'b'::TSQUERY)::slop(2)",
               columns, false, SegmentationAnalyzerProvider,
               "only valid on a phrase");
}

TEST_F(SearchFilterBuilderTest, test_SlopModifierInsideOr) {
  // ts_phrase('a b')::slop(2) || ts_phrase('c d') -- the slop cast sits
  // on one leg of a foldable combinator. The fold renders the leg back
  // into structured text (RenderCast slop branch + whitelist), and the
  // re-bound phrase leaf consumes the budget; the other leg stays exact.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  auto or_filter = AddDisjunction(expected);
  AddSloppyPhraseFilter(or_filter, 1, {"a", "b"}, 2);
  AddPhraseFilter(or_filter, 1, {"c", "d"});
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "(ts_phrase('a b')::slop(2) || ts_phrase('c d'))",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SlopModifierOnTsqueryPhrasePart) {
  // Slop on an argument of tsquery_phrase: per-part slop has no ES
  // analog and the composite phrase cannot honor it. Same rule
  // covers `##` legs (both go through EmitPhraseSeq).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};  // unused on the negative path
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "tsquery_phrase(ts_phrase('hello')::slop(1), "
               "ts_phrase('world'), 3)",
               columns, false, SegmentationAnalyzerProvider,
               "must not carry a slop modifier");
}

TEST_F(SearchFilterBuilderTest, test_SlopModifierOnNullEmpty) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  AddChild<irs::Empty>(expected);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ NULL::TSQUERY::slop(2)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SlopModifierOnTsqueryPhraseRejected) {
  // tsquery_phrase(...)::slop(2) -- same rule as `##`.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};  // unused on the negative path
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "tsquery_phrase(ts_phrase('hello'), ts_phrase('world'), "
               "3)::slop(2)",
               columns, false, SegmentationAnalyzerProvider,
               "only valid on a phrase");
}

TEST_F(SearchFilterBuilderTest, test_SlopModifierTokenizeChainOnBareString) {
  // 'quick fox'::tokenize('keyword')::slop(2): both modifier casts
  // throw at runtime, so neither folds away. 'keyword' makes the inner
  // text a single raw term, and slop on a term leaf is rejected.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};  // unused on the negative path
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ "
               "'quick fox'::tokenize('keyword')::slop(2)",
               columns, false, SegmentationAnalyzerProvider,
               "only valid on a phrase");
}

TEST_F(SearchFilterBuilderTest, test_SlopModifierOnTSQueryBoost) {
  // (ts_phrase('a b') ^ 2.0)::slop(3): `^` folds the factor into the
  // TSQUERY value's boost child and the structured text re-binds to
  // the phrase, which consumes the budget. Equivalent to
  // ts_phrase('a b')::boost(2.0)::slop(3).
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};
  AddSloppyPhraseFilter(expected, 1, {"a", "b"}, 3).SetBoost(2.0f);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "(ts_phrase('a b') ^ 2.0)::slop(3)",
               columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_SlopModifierOnOrRejected) {
  // (x || y)::slop(N) -- distributing the budget over a boolean
  // combinator is ambiguous; rejected like every non-phrase leaf.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};  // unused on the negative path
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "(ts_phrase('a') || ts_phrase('b'))::slop(2)",
               columns, false, SegmentationAnalyzerProvider,
               "only valid on a phrase");
}

TEST_F(SearchFilterBuilderTest, test_SlopModifierNonIntegralRejected) {
  // ::slop(1.5) -- the type binder uses a strict cast (mirrors
  // ParsePhraseGap), so a fractional budget errors instead of silently
  // rounding to 2.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "category"}};
  irs::BooleanFilter expected{TestAccount()};  // unused on the negative path
  AssertFilter(expected,
               "SELECT * FROM foo WHERE category @@ "
               "ts_phrase('a b')::slop(1.5)",
               columns, false, SegmentationAnalyzerProvider, "budget must be");
}

// ===========================================================================
// Structured text values -- a constant TSQUERY whose text is a whitelisted
// constructor expression (the prepared-parameter path through
// BuildTSQueryValue): accepted shapes compile structurally; everything else
// degrades to tokenizing the raw text, never executing it. With the identity
// (keyword) analyzer the fallback is a single ByTerm carrying the raw text
// verbatim, which pins both the rejection and the searched-not-executed
// behaviour.
// ===========================================================================

std::string SqlQuoted(std::string_view text) {
  std::string out = "'";
  for (char c : text) {
    out += c;
    if (c == '\'') {
      out += c;
    }
  }
  out += "'";
  return out;
}

TEST_F(SearchFilterBuilderTest, test_TSQueryValue_StructuredLike) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddLikeFilter(expected, 1, "kek%");
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ " + SqlQuoted("ts_like('kek%')"),
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryValue_StructuredPhrase) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddPhraseFilter(expected, 1, {"quick", "brown"});
  AssertFilter(
    expected,
    "SELECT * FROM foo WHERE b @@ " + SqlQuoted("ts_phrase('quick brown')"),
    columns, true, SegmentationAnalyzerProvider);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryValue_StructuredComposite) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  auto conj = AddConjunction(expected);
  conj.node->SetBoost(2.5f);
  AddLikeFilter(conj, 1, "a%");
  AddLikeFilter(conj, 1, "b%");
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ " +
                 SqlQuoted("((ts_like('a%') && ts_like('b%')) ^ 2.5)"),
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryValue_StructuredNumericAliasCast) {
  // 1::INT4 inside structured text: SQL alias names resolve through the
  // whitelist's name -> LogicalTypeId transform.
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  irs::BooleanFilter expected{TestAccount()};
  AddEditDistanceFilter(expected, 1, "fax", 1, false);
  AssertFilter(expected,
               "SELECT * FROM foo WHERE b @@ " +
                 SqlQuoted("ts_levenshtein('fax', 1::INT4, false)"),
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryValue_FallbackShapes) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  for (std::string_view text : {
         std::string_view{"main.ts_like('k')"},
         std::string_view{"ts_like(x := 'k')"},
         std::string_view{"ts_phrase(foo := 'k')"},
         std::string_view{"ts_like(DISTINCT 'k')"},
         std::string_view{"ts_levenshtein('k', try_cast('1' AS INTEGER))"},
         std::string_view{"ts_like('k'::VARCHAR)"},
         std::string_view{"(SELECT 1)"},
       }) {
    irs::BooleanFilter expected{TestAccount()};
    AddTermFilter<std::string_view>(expected, 1, text);
    AssertFilter(expected, "SELECT * FROM foo WHERE b @@ " + SqlQuoted(text),
                 columns, true);
  }
}

TEST_F(SearchFilterBuilderTest, test_TSQueryValue_DepthCapFallback) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  std::string text = "1";
  for (int i = 0; i < 70; ++i) {
    text.insert(0, "- ");
  }
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{text});
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ " + SqlQuoted(text),
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryValue_NodeCapFallback) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  std::string text = "ts_any(list_value(";
  for (int i = 0; i < 5000; ++i) {
    if (i != 0) {
      text += ", ";
    }
    text += "'a'";
  }
  text += "))";
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{text});
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ " + SqlQuoted(text),
               columns, true);
}

TEST_F(SearchFilterBuilderTest, test_TSQueryValue_SizeCapFallback) {
  std::vector<ColumnSpec> columns{
    {.id = 1, .type = duckdb::LogicalType::VARCHAR, .name = "b"}};
  std::string text = "ts_like('" + std::string(70 * 1024, 'x') + "')";
  irs::BooleanFilter expected{TestAccount()};
  AddTermFilter<std::string_view>(expected, 1, std::string_view{text});
  AssertFilter(expected, "SELECT * FROM foo WHERE b @@ " + SqlQuoted(text),
               columns, true);
}

TEST(DeferredCheckTest, wildcard_check_copies_and_compares) {
  irs::analysis::WildcardTokenizer analyzer{TestAccount(), nullptr, 3};
  auto wildcard = irs::MakeTrackedObject<irs::ByWildcardNGram>(TestAccount());
  *wildcard->mutable_field_id() = 2;
  *wildcard->mutable_options() = irs::ByWildcardNGramOptions{
    TestAccount(), "foo%bar", analyzer, false, false};
  wildcard->mutable_options()->store_field_id = 1;
  ASSERT_NE(nullptr, wildcard->options().matcher);
  const auto check =
    sdb::connector::MakeWildcardCheck(*wildcard, 1, duckdb::LogicalType::BLOB);
  const auto& original = check.check->Cast<duckdb::ExpressionFilter>();
  const auto copy = original.Copy();
  EXPECT_TRUE(copy->Equals(original));
}

}  // namespace
