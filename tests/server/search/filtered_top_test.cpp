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

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstdint>
#include <cstring>
#include <functional>
#include <iresearch/common/allocator.hpp>
#include <iresearch/index/table_filter_iterator.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/planner/expression/bound_comparison_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/search/detail/doc_collector.hpp>
#include <iresearch/search/detail/table_filter.hpp>
#include <iresearch/search/detail/window.hpp>
#include <iresearch/search/filters/boolean_filter.hpp>
#include <iresearch/search/filters/filter_optimizer.hpp>
#include <iresearch/search/scorers/bm25.hpp>
#include <iresearch/search/scorers/scorer.hpp>
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "search/support/score_prune.hpp"

namespace sdb::test {
namespace {

using namespace ::tests::score_prune;

class FilteredTopTestCase : public ScorePruneScoringTestCase {};

std::unique_ptr<duckdb::ExpressionFilter> ScoreBelow(irs::score_t bound) {
  return std::make_unique<duckdb::ExpressionFilter>(
    duckdb::BoundComparisonExpression::Create(
      duckdb::ExpressionType::COMPARE_LESSTHAN,
      std::make_unique<duckdb::BoundReferenceExpression>(
        duckdb::LogicalType::FLOAT, 0),
      std::make_unique<duckdb::BoundConstantExpression>(
        duckdb::Value::FLOAT(bound))));
}

// Top-k executor that applies a score cutoff between the scored plan and the
// collector -- the production row-filter shape for `is_score`: docs with
// score >= `reject_score` are dropped before they reach the collector, so
// only passing scores ever lift its threshold.
uint64_t ExecuteTopKFiltered(const tests::Reader& reader,
                             const irs::Filter& filter,
                             const irs::Scorer& scorer, size_t k,
                             bool /*score_prune*/, irs::score_t reject_score,
                             std::span<irs::ScoreDoc> hits) {
  SDB_ASSERT(k == hits.size());

  // Score filter `score < reject_score` as an ExpressionFilter over the single
  // score column -- the shape `ColFilterChain::FilterScores` applies.
  const auto score_filter = ScoreBelow(reject_score);

  duckdb::Connection con{irs::Runtime::Get().Db()};
  duckdb::ClientContext& ctx = *con.context;

  auto& allocator = duckdb::Allocator::DefaultAllocator();
  irs::StatsArena stats_arena{allocator};
  irs::PreparedCollector prepare_collector{filter, scorer, stats_arena, 1};
  std::vector<irs::QueryBuilder::ptr> queries;
  queries.reserve(reader.size());
  for (auto& segment : reader) {
    queries.emplace_back(
      filter.PrepareSegment(segment, {.collector = prepare_collector.Get()}));
  }
  prepare_collector.Finish();

  irs::ColFilterStateCache filter_states;
  auto& score_state = filter_states.State(ctx, *score_filter);

  std::atomic<irs::score_t> score_threshold{
    std::numeric_limits<irs::score_t>::lowest()};
  irs::LoserScoreCollector collector{score_threshold, hits};
  irs::ColumnArgsFetcher fetcher;

  constexpr uint32_t kBatch = irs::doc_limits::kMinCapacity;
  irs::SlackBuf<irs::doc_id_t, kBatch, irs::doc_limits::kDocsSlack> docs;
  irs::SlackBuf<irs::score_t, kBatch, irs::doc_limits::kScoresSlack> scores;

  uint32_t seg_idx = 0;
  for (auto& segment : reader) {
    fetcher.Clear();
    auto& query = queries[seg_idx];
    collector.SetSegment(seg_idx++);
    if (!query) {
      continue;
    }
    auto plan = query->PlanScored({.scorer = scorer, .fetcher = fetcher});
    if (!plan) {
      continue;
    }
    const irs::doc_id_t end = segment.Docs();
    for (auto min = irs::doc_limits::kMin; min < end; min += kBatch) {
      const auto max = std::min<irs::doc_id_t>(min + kBatch, end);
      const auto n = plan->Run(min, max, docs.data(), scores.data());
      if (n == 0) {
        continue;
      }
      const auto passing = irs::ColFilterChain::FilterDocsScores(
        *score_filter, score_state, docs.data(), scores.data(), n);
      collector.AddDocs(docs.data(), passing, scores.data());
    }
  }

  std::sort(hits.data(), hits.data() + collector.AcceptedCount(),
            [](const irs::ScoreDoc& l, const irs::ScoreDoc& r) {
              return l.score > r.score;
            });
  return collector.TotalMatches();
}

struct ScoreBound {
  const duckdb::TableFilter& filter;
  duckdb::TableFilterState& state;
  irs::score_t value;
};

class RowRuns final : public irs::detail::TableFilter {
 public:
  RowRuns(irs::doc_id_t run, const ScoreBound* bound) noexcept
    : _run{run}, _bound{bound} {}

  bool Keeps(irs::doc_id_t doc, irs::score_t score) const noexcept {
    return KeepsRow(doc) && (_bound == nullptr || score < _bound->value);
  }

  bool Ordered() const noexcept { return _ordered; }

  bool Foldable() const noexcept final { return !_bound; }

  double Share() const final { return irs::detail::kUnknownShare; }

  irs::doc_id_t Live(irs::doc_id_t doc) final {
    if (KeepsRow(doc)) {
      return doc;
    }
    const auto next = (int64_t{doc} / _run + 1) * _run;
    return next < irs::doc_limits::kEOF ? static_cast<irs::doc_id_t>(next)
                                        : irs::doc_limits::kEOF;
  }

  uint64_t CountAndClear(irs::doc_id_t base, uint64_t* mask,
                         uint32_t words) final {
    const uint64_t kept = NarrowRows(base, mask, mask, words);
    std::memset(mask, 0, words * sizeof(uint64_t));
    return kept;
  }

  uint32_t Narrow(irs::doc_id_t* docs, irs::score_t* scores, uint32_t n) final {
    if (_bound != nullptr) {
      n = static_cast<uint32_t>(irs::ColFilterChain::FilterDocsScores(
        _bound->filter, _bound->state, docs, scores, n));
    }
    uint32_t kept = 0;
    for (uint32_t i = 0; i != n; ++i) {
      if (!See(docs[i])) {
        continue;
      }
      docs[kept] = docs[i];
      if (scores != nullptr) {
        scores[kept] = scores[i];
      }
      ++kept;
    }
    return kept;
  }

  uint32_t Narrow(irs::doc_id_t base, const uint64_t* in, uint64_t* out,
                  irs::score_t* scores, uint32_t words) final {
    if (_bound != nullptr) {
      irs::ColFilterChain::FilterMaskScores(_bound->filter, _bound->state, in,
                                            out, scores, words);
      in = out;
    }
    return NarrowRows(base, in, out, words);
  }

 private:
  bool KeepsRow(irs::doc_id_t doc) const noexcept {
    return doc / _run % 2 == 0;
  }

  uint32_t NarrowRows(irs::doc_id_t base, const uint64_t* in, uint64_t* out,
                      uint32_t words) {
    uint32_t kept = 0;
    for (uint32_t w = 0; w != words; ++w) {
      auto word = in[w];
      for (auto bits = in[w]; bits != 0; bits &= bits - 1) {
        const auto bit = static_cast<uint32_t>(std::countr_zero(bits));
        if (See(base + w * 64 + bit)) {
          ++kept;
        } else {
          word &= ~(uint64_t{1} << bit);
        }
      }
      out[w] = word;
    }
    return kept;
  }

  bool See(irs::doc_id_t doc) noexcept {
    _ordered &= doc > _last;
    _last = doc;
    return KeepsRow(doc);
  }

  irs::doc_id_t _run;
  const ScoreBound* _bound;
  irs::doc_id_t _last = irs::doc_limits::kInvalid;
  bool _ordered = true;
};

std::vector<irs::score_t> FilteredRanking(const tests::Reader& reader,
                                          const irs::Filter& filter,
                                          const irs::Scorer& scorer,
                                          irs::doc_id_t run,
                                          const ScoreBound* bound, size_t k) {
  irs::StatsArena stats{duckdb::Allocator::DefaultAllocator()};
  const auto queries = PrepareScored(reader, filter, scorer, stats);
  const RowRuns rows{run, bound};
  constexpr uint32_t kBatch = irs::doc_limits::kMinCapacity;
  irs::SlackBuf<irs::doc_id_t, kBatch, irs::doc_limits::kDocsSlack> docs;
  irs::SlackBuf<irs::score_t, kBatch, irs::doc_limits::kScoresSlack> scores;
  std::vector<irs::score_t> out;
  for (size_t i = 0; i != reader.size(); ++i) {
    if (!queries[i] || irs::QueryBuilder::IsEmpty(*queries[i])) {
      continue;
    }
    irs::ColumnArgsFetcher fetcher;
    auto plan = queries[i]->PlanScored({.scorer = scorer, .fetcher = fetcher});
    const irs::doc_id_t end = reader[i].Docs();
    for (auto min = irs::doc_limits::kMin; min < end; min += kBatch) {
      const auto max = std::min<irs::doc_id_t>(min + kBatch, end);
      const auto n = plan->Run(min, max, docs.data(), scores.data());
      for (uint32_t j = 0; j != n; ++j) {
        if (rows.Keeps(docs.data()[j], scores.data()[j])) {
          out.emplace_back(scores.data()[j]);
        }
      }
    }
  }
  absl::c_sort(out, std::greater<>{});
  out.resize(std::min(out.size(), k));
  return out;
}

struct TableTop {
  std::vector<irs::score_t> scores;
  bool ordered = true;
};

TableTop TopThroughTable(const tests::Reader& reader, const irs::Filter& filter,
                         const irs::Scorer& scorer, irs::doc_id_t run,
                         const ScoreBound* bound, size_t k, bool prune) {
  irs::StatsArena stats{duckdb::Allocator::DefaultAllocator()};
  const auto queries = PrepareScored(reader, filter, scorer, stats);
  std::vector<irs::ScoreDoc> hits(k);
  std::atomic<irs::score_t> threshold{
    std::numeric_limits<irs::score_t>::lowest()};
  irs::LoserScoreCollector collector{threshold, hits};
  TableTop out;
  for (size_t i = 0; i != reader.size(); ++i) {
    if (!queries[i] || irs::QueryBuilder::IsEmpty(*queries[i])) {
      continue;
    }
    collector.SetSegment(static_cast<uint32_t>(i));
    irs::ColumnArgsFetcher fetcher;
    RowRuns rows{run, bound};
    auto plan = queries[i]->PlanTop({.scorer = scorer,
                                     .fetcher = fetcher,
                                     .table = &rows,
                                     .prune = prune,
                                     .bounds = true,
                                     .k = static_cast<uint32_t>(k)});
    if (!plan) {
      continue;
    }
    plan->Run(irs::doc_limits::kMin, irs::doc_limits::kEOF, collector);
    out.ordered &= rows.Ordered();
  }
  for (size_t j = 0; j != collector.AcceptedCount(); ++j) {
    out.scores.emplace_back(hits[j].score);
  }
  absl::c_sort(out.scores, std::greater<>{});
  return out;
}

// Anti-correlated row filter: the highest-scoring docs all FAIL the filter and
// only lower-scoring docs pass. Block-max score pruning must NOT skip the
// (low-scoring) passing blocks just because high scorers dominate -- because
// the threshold is the kth-best *passing* score, the rejected high scorers
// never lift it. Proven by equality with the unpruned baseline (which cannot
// skip): if pruning wrongly skipped a passing block, its top-k would differ.
TEST_P(FilteredTopTestCase, FilteredAntiCorrelatedKeepsLowScorers) {
  auto scorer = irs::BM25{irs::BM25::K(), irs::BM25::B()};
  auto reader = CreateLargeIndex(scorer, 10);  // single segment, ~4200 docs
  ASSERT_EQ(1, reader.size());

  // `content` is space-tokenized with Freq | Norm, so a term's bm25 score
  // varies with document length -- unlike the single-term topic/category
  // fields, this gives the score cutoff below something to partition.
  auto filter = ParseQuery("content:quantum");
  ASSERT_NE(nullptr, filter);

  // 1. Identify the top scorers with a brute-force (unpruned) pass.
  constexpr size_t kReject = irs::doc_limits::kBlockSize + 14;
  std::vector<irs::ScoreDoc> top(kReject);
  const auto df =
    irs::ExecuteTopK(reader, *filter, scorer, kReject, false, std::span{top});
  ASSERT_GT(df, irs::doc_limits::kBlockSize)
    << "term df must exceed kBlockSize so block-max skip can engage";
  ASSERT_GE(df, kReject);

  // 2. Reject the top scorers via a score cutoff (the kReject-th best score):
  // `score < cutoff` keeps only the strictly lower scorers. `top` is sorted
  // descending, so top[kReject - 1] is the cutoff.
  const irs::score_t cutoff = top[kReject - 1].score;
  ASSERT_LT(cutoff, top[0].score) << "need score variation to reject a subset";

  // 3. Filtered top-k: pruning (block-max skip ON) vs baseline (skip OFF),
  // both through the TableFilterDocIterator score filter.
  constexpr size_t kTopK = 10;
  std::vector<irs::ScoreDoc> pruned_hits(kTopK);
  std::vector<irs::ScoreDoc> base_hits(kTopK);

  const auto pruned_count = ExecuteTopKFiltered(
    reader, *filter, scorer, kTopK, true, cutoff, std::span{pruned_hits});
  const auto base_count = ExecuteTopKFiltered(
    reader, *filter, scorer, kTopK, false, cutoff, std::span{base_hits});

  const auto pruned_k = std::min<size_t>(pruned_count, kTopK);
  const auto base_k = std::min<size_t>(base_count, kTopK);

  ASSERT_GT(base_k, 0u)
    << "lower-scoring passing docs must exist below the top";
  ASSERT_EQ(base_k, pruned_k) << "pruned top-k size differs from baseline";

  // 4. Pruning must return exactly the baseline's filtered top-k, and none of
  //    the rejected high scorers (score >= cutoff) may leak through.
  for (size_t i = 0; i < base_k; ++i) {
    EXPECT_EQ(base_hits[i].doc, pruned_hits[i].doc)
      << "pruning dropped/reordered a passing doc at position " << i;
    EXPECT_FLOAT_EQ(base_hits[i].score, pruned_hits[i].score)
      << "score mismatch at position " << i;
    EXPECT_LT(pruned_hits[i].score, cutoff)
      << "a rejected high scorer leaked into the filtered top-k at position "
      << i;
  }
}

TEST_P(FilteredTopTestCase, TableFilteredTopMatchesFilteredRanking) {
  auto scorer = irs::BM25{irs::BM25::K(), irs::BM25::B()};
  auto reader = CreateLargeIndex(scorer, 40);
  std::vector<std::pair<std::string, irs::Filter::ptr>> filters;
  for (const std::string_view query : {
         "content:quantum content:index",
         "content:quantum content:index content:search",
         "topic:database topic:physics topic:search",
         "topic:database content:quantum content:index content:search",
         "topic:database topic:physics -content:quantum",
         "+topic:database content:quantum",
         "+topic:database -content:index",
       }) {
    filters.emplace_back(std::string{query}, ParseQuery(query));
  }
  {
    auto root = std::make_unique<irs::BooleanFilter>();
    for (const std::string_view term : {"database", "physics", "search"}) {
      root->Add(
        irs::TermClause{
          .field = kTopicId,
          .term = irs::bstring{irs::ViewCast<irs::byte_type>(term)},
        },
        irs::Occur::Should);
    }
    for (const std::string_view term : {"quantum", "index"}) {
      root->Add(
        irs::TermClause{
          .field = kContentId,
          .term = irs::bstring{irs::ViewCast<irs::byte_type>(term)},
        },
        irs::Occur::Should);
    }
    root->SetMinShouldMatch(2);
    irs::Filter::ptr filter = std::move(root);
    irs::Optimize(filter);
    filters.emplace_back(
      "2 of topic:database|physics|search content:quantum|index",
      std::move(filter));
  }
  constexpr auto kAllRows = std::numeric_limits<irs::doc_id_t>::max();
  duckdb::Connection con{irs::Runtime::Get().Db()};
  for (const auto& [query, filter] : filters) {
    ASSERT_NE(nullptr, filter);
    auto distinct = FilteredRanking(reader, *filter, scorer, kAllRows, nullptr,
                                    std::numeric_limits<size_t>::max());
    distinct.erase(std::unique(distinct.begin(), distinct.end()),
                   distinct.end());
    std::vector<irs::score_t> values;
    if (const auto n = distinct.size(); n >= 2) {
      values.emplace_back((distinct[0] + distinct[1]) / 2);
      if (n >= 3) {
        values.emplace_back((distinct[n - 3] + distinct[n - 2]) / 2);
      }
    }
    std::vector<std::unique_ptr<duckdb::ExpressionFilter>> below;
    irs::ColFilterStateCache states;
    std::vector<ScoreBound> bounds;
    for (const auto value : values) {
      const auto& score_filter = *below.emplace_back(ScoreBelow(value));
      bounds.emplace_back(score_filter,
                          states.State(*con.context, score_filter), value);
    }
    std::vector<const ScoreBound*> cases{nullptr};
    for (const auto& bound : bounds) {
      cases.emplace_back(&bound);
    }
    for (const auto* bound : cases) {
      for (const irs::doc_id_t run :
           std::array<irs::doc_id_t, 4>{64, 300, 4133, kAllRows}) {
        for (const size_t k : {1, 10, 100}) {
          const auto expected =
            FilteredRanking(reader, *filter, scorer, run, bound, k);
          ASSERT_FALSE(expected.empty());
          for (const bool prune : {false, true}) {
            SCOPED_TRACE(testing::Message()
                         << query << " run=" << run
                         << " bound=" << (bound != nullptr ? bound->value : 0.F)
                         << " k=" << k << " prune=" << prune);
            const auto actual =
              TopThroughTable(reader, *filter, scorer, run, bound, k, prune);
            EXPECT_TRUE(actual.ordered);
            ASSERT_EQ(expected.size(), actual.scores.size());
            for (size_t i = 0; i != expected.size(); ++i) {
              EXPECT_FLOAT_EQ(expected[i], actual.scores[i]) << i;
            }
          }
        }
      }
    }
  }
}

INSTANTIATE_TEST_SUITE_P(
  FilteredTopTest, FilteredTopTestCase,
  ::testing::Combine(::testing::ValuesIn(::tests::kDirParams)),
  FilteredTopTestCase::to_string);

}  // namespace
}  // namespace sdb::test
