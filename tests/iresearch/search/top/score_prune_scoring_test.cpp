////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include <array>
#include <cstring>
#include <optional>
#include <ostream>
#include <span>
#include <string>
#include <utility>

template<typename T1, typename T2>
std::ostream& operator<<(std::ostream& os, const std::pair<T1, T2>& p) {
  return os << "(" << p.first << ", " << p.second << ")";
}

#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/formats/posting/score_bound_writer.hpp"
#include "iresearch/index/norm.hpp"
#include "iresearch/search/parser/query_parser.hpp"
#include "iresearch/search/top/doc_collector.hpp"
#include "iresearch/search/plan/table_filter.hpp"
#include "iresearch/search/bitset/window.hpp"
#include "iresearch/search/filters/boolean.hpp"
#include "iresearch/search/filters/optimizer.hpp"
#include "iresearch/search/scorers/bm25.hpp"
#include "iresearch/search/scorers/dfi.hpp"
#include "iresearch/search/scorers/indri_dirichlet.hpp"
#include "iresearch/search/scorers/lm_dirichlet.hpp"
#include "iresearch/search/scorers/lm_jelinek_mercer.hpp"
#include "iresearch/search/scorers/raw_tf.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/search/scorers/options.hpp"
#include "iresearch/search/scorers/tfidf.hpp"
#include "iresearch/utils/basic_types.hpp"

#include "tests/iresearch/index/index_test.hpp"
#include "tests/iresearch/search/support/score_prune.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using namespace tests;
using namespace tests::score_prune;

struct DocRange {
  irs::doc_id_t begin;
  irs::doc_id_t end;
};

std::vector<irs::score_t> ScoresOverRanges(const irs::QueryBuilder& query,
                                           const irs::Scorer& scorer,
                                           std::span<const DocRange> ranges,
                                           irs::doc_id_t end) {
  irs::ColumnArgsFetcher fetcher;
  auto plan = query.PlanScored({.scorer = scorer, .fetcher = fetcher});
  constexpr uint32_t kBatch = irs::doc_limits::kMinCapacity;
  irs::SlackBuf<irs::doc_id_t, kBatch, irs::doc_limits::kDocsSlack> docs;
  irs::SlackBuf<irs::score_t, kBatch, irs::doc_limits::kScoresSlack> scores;
  std::vector<irs::score_t> out(end, -1);
  for (const auto& range : ranges) {
    for (auto min = range.begin; min < range.end; min += kBatch) {
      const auto max = std::min<irs::doc_id_t>(min + kBatch, range.end);
      const auto n = plan->Run(min, max, docs.data(), scores.data());
      for (uint32_t i = 0; i != n; ++i) {
        out[docs.data()[i]] = scores.data()[i];
      }
    }
  }
  return out;
}

struct ContentDocs {
  std::string_view content;
  size_t count;
};

std::string ContentJson(std::span<const ContentDocs> groups) {
  std::string json;
  for (const auto& group : groups) {
    for (size_t i = 0; i != group.count; ++i) {
      absl::StrAppend(&json, json.empty() ? "[" : ",", R"({"content":")",
                      group.content, R"("})");
    }
  }
  absl::StrAppend(&json, "]");
  return json;
}

// TFIDF single-term, 4200 docs (~1260 matching "database" = ~10 blocks)
TEST_P(ScorePruneScoringTestCase, TfidfPrunedVsBaseline) {
  auto scorer = irs::TFIDF{true};
  auto reader = CreateLargeIndex(scorer, 10);

  auto filter = ParseQuery("topic:database");
  ASSERT_NE(nullptr, filter);

  ComparePrunedVsBaseline(reader, *filter, scorer, 10);
}

// Scorers beyond bm25/tfidf that persist score bounds. Each is monotone in the
// quantity its bound stores, so the pruned top-K has to match the unpruned one.
TEST_P(ScorePruneScoringTestCase, LmJelinekMercerPrunedVsBaseline) {
  auto scorer = irs::LMJelinekMercer{0.7f};
  auto reader = CreateLargeIndex(scorer, 10);
  auto filter = ParseQuery("topic:database");
  ASSERT_NE(nullptr, filter);
  ComparePrunedVsBaseline(reader, *filter, scorer, 10);
}

TEST_P(ScorePruneScoringTestCase, LmDirichletPrunedVsBaseline) {
  auto scorer = irs::LMDirichlet{2000.f};
  auto reader = CreateLargeIndex(scorer, 10);
  auto filter = ParseQuery("topic:database");
  ASSERT_NE(nullptr, filter);
  ComparePrunedVsBaseline(reader, *filter, scorer, 10);
}

TEST_P(ScorePruneScoringTestCase, DfiPrunedVsBaseline) {
  auto scorer = irs::DFI{irs::DFIMeasure::Standardized};
  auto reader = CreateLargeIndex(scorer, 10);
  auto filter = ParseQuery("topic:database");
  ASSERT_NE(nullptr, filter);
  ComparePrunedVsBaseline(reader, *filter, scorer, 10);
}

TEST_P(ScorePruneScoringTestCase, RawTfPrunedVsBaseline) {
  auto scorer = irs::RawTF{};
  auto reader = CreateLargeIndex(scorer, 10);
  auto filter = ParseQuery("topic:database");
  ASSERT_NE(nullptr, filter);
  ComparePrunedVsBaseline(reader, *filter, scorer, 10);
}

// Matching the baseline is only meaningful if pruning actually skipped
// something, so each of these must also reach fewer documents than the run
// that cannot skip.
TEST_P(ScorePruneScoringTestCase, PruningIsTakenForBoundedScorers) {
  auto reached = [&](const tests::Reader& reader, const irs::Filter& filter,
                     const irs::Scorer& scorer, bool prune) {
    constexpr size_t k = 10;
    std::vector<irs::ScoreDoc> hits(k);
    return prune ? irs::ExecuteTopK(reader, filter, scorer, k, true,
                                    std::span{hits})
                 : irs::ExecuteTopK(reader, filter, scorer, k, false,
                                    std::span{hits});
  };

  auto check = [&](const irs::Scorer& scorer, std::string_view name) {
    SCOPED_TRACE(name);
    auto reader = CreateLargeIndex(scorer, 10);
    auto filter = ParseQuery("topic:database");
    ASSERT_NE(nullptr, filter);
    EXPECT_LT(reached(reader, *filter, scorer, true),
              reached(reader, *filter, scorer, false));
  };

  check(irs::LMJelinekMercer{0.7f}, "lm_jelinek_mercer");
  check(irs::LMDirichlet{2000.f}, "lm_dirichlet");
  check(irs::DFI{irs::DFIMeasure::Standardized}, "dfi");
  check(irs::RawTF{}, "raw_tf");
}

// indri_dirichlet has the same monotonicity as lm_dirichlet but no floor at
// zero, and it scores negative whenever tf < mu * P(t|C). Pruning drops rows in
// that regime, so it must claim no bound and build no writer -- restoring them
// needs a fix for negative scores first.
TEST_P(ScorePruneScoringTestCase, IndriDirichletClaimsNoBounds) {
  const irs::IndriDirichlet scorer{2000.f};
  EXPECT_EQ(nullptr, scorer.PrepareScoreBoundWriter());
  EXPECT_EQ(nullptr, scorer.PrepareScoreBoundSource());

  auto reader = CreateLargeIndex(scorer, 10);
  auto filter = ParseQuery("topic:database");
  ASSERT_NE(nullptr, filter);
  ComparePrunedVsBaseline(reader, *filter, scorer, 10);
}

// The bound type is what gates pruning, so pin the classification each scorer
// reports and that the ones claiming a bound can build the writer and source
// that back it.
TEST(score_prune_bound_type_test, reported_bound_types) {
  // One persisted options set per bound type, probed through Compatible: that
  // is what actually gates pruning. bm25(1.2, 0.75) also stands in for a
  // parameterised MinNorm writer, which only an equal-b bm25 may read.
  const irs::ScorerOptions max_freq{irs::RawTF::Options{}};
  const irs::ScorerOptions div_norm{irs::LMJelinekMercer::Options{}};
  const irs::ScorerOptions min_norm{irs::LMDirichlet::Options{}};
  const irs::ScorerOptions min_norm_b{
    irs::BM25::Options{.k1 = 1.2f, .b = 0.75f}};
  const irs::ScorerOptions none{irs::IndriDirichlet::Options{}};

  // `param_free` is false for a scorer whose argmax is parameterised, which is
  // only ever bm25 under MinNorm: it may read no parameter-free pair, and no
  // parameter-free scorer may read its pair.
  auto check = [&](const irs::Scorer& scorer,
                   irs::Scorer::ScoreBoundType expected,
                   bool param_free = true) {
    using BT = irs::Scorer::ScoreBoundType;
    EXPECT_EQ(expected == BT::MaxFreq && param_free,
              scorer.Compatible(max_freq));
    EXPECT_EQ(expected == BT::DivNorm && param_free,
              scorer.Compatible(div_norm));
    EXPECT_EQ(expected == BT::MinNorm && param_free,
              scorer.Compatible(min_norm));
    EXPECT_FALSE(scorer.Compatible(none));
    if (expected == irs::Scorer::ScoreBoundType::None) {
      EXPECT_EQ(nullptr, scorer.PrepareScoreBoundWriter());
      EXPECT_EQ(nullptr, scorer.PrepareScoreBoundSource());
    } else {
      EXPECT_NE(nullptr, scorer.PrepareScoreBoundWriter());
      EXPECT_NE(nullptr, scorer.PrepareScoreBoundSource());
    }
  };

  using BoundType = irs::Scorer::ScoreBoundType;
  check(irs::RawTF{}, BoundType::MaxFreq);
  check(irs::LMJelinekMercer{0.7f}, BoundType::DivNorm);
  check(irs::LMDirichlet{2000.f}, BoundType::MinNorm);
  check(irs::DFI{irs::DFIMeasure::Standardized}, BoundType::MinNorm);
  check(irs::DFI{irs::DFIMeasure::Saturated}, BoundType::MinNorm);
  check(irs::DFI{irs::DFIMeasure::ChiSquared}, BoundType::MinNorm);
  check(irs::IndriDirichlet{2000.f}, BoundType::None);
  check(irs::TFIDF{true}, BoundType::DivNorm);
  check(irs::TFIDF{false}, BoundType::MaxFreq);
  check(irs::BM25{1.2f, 0.75f}, BoundType::MinNorm, /*param_free=*/false);
  check(irs::BM25{1.2f, 0.f}, BoundType::MaxFreq);
  check(irs::BM25{1.2f, 1.f}, BoundType::DivNorm);
  check(irs::BM25{0.f, 0.75f}, BoundType::None);

  // A MinNorm pair written for bm25(b=0.75) is its argmax, not anyone else's.
  EXPECT_TRUE((irs::BM25{2.0f, 0.75f}.Compatible(min_norm_b)));
  EXPECT_FALSE((irs::BM25{1.2f, 0.5f}.Compatible(min_norm_b)));
  EXPECT_FALSE((irs::LMDirichlet{2000.f}.Compatible(min_norm_b)));
  EXPECT_FALSE(
    (irs::DFI{irs::DFIMeasure::Standardized}.Compatible(min_norm_b)));

  // kScoreBoundAvgDL and kScoreBoundBM25 both report MinNorm but pick a
  // different argmax, so the avg_dl mode has to agree as well.
  EXPECT_FALSE((irs::BM25{1.2f, 0.75f, false, /*approximate=*/false}.Compatible(
    min_norm_b)));
}

// Pruning has to do something, not merely be harmless: the pruned run reaches
// fewer documents than the one that cannot skip. Which iterator serves it is
// not visible from here -- the load test watches that, through the documents
// TOP_100 reports over an index with score bounds.
TEST_P(ScorePruneScoringTestCase, PruningIsTaken) {
  auto scorer = irs::BM25{irs::BM25::K(), irs::BM25::B()};
  auto reader = CreateLargeIndex(scorer, 40);
  constexpr size_t k = 10;

  auto reached = [&](const irs::Filter& filter, bool prune) {
    std::vector<irs::ScoreDoc> hits(k);
    return prune ? irs::ExecuteTopK(reader, filter, scorer, k, true,
                                    std::span{hits})
                 : irs::ExecuteTopK(reader, filter, scorer, k, false,
                                    std::span{hits});
  };

  {
    SCOPED_TRACE("single term");
    auto filter = ParseQuery("topic:database");
    ASSERT_NE(nullptr, filter);
    EXPECT_LT(reached(*filter, true), reached(*filter, false));
  }

  {
    SCOPED_TRACE("terms that add up");
    irs::BooleanFilter filter;
    filter.SetMergeType(irs::ScoreMergeType::Sum);
    filter.Add(
      irs::TermClause{
        .field = ColumnIdFor("content"),
        .term = irs::bstring{irs::ViewCast<irs::byte_type>(
          std::string_view{"index"})},
      },
      irs::Occur::Should);
    filter.Add(
      irs::TermClause{
        .field = ColumnIdFor("content"),
        .term = irs::bstring{irs::ViewCast<irs::byte_type>(
          std::string_view{"search"})},
      },
      irs::Occur::Should);
    filter.SetMinShouldMatch(1);
    EXPECT_LT(reached(filter, true), reached(filter, false));
  }

  {
    SCOPED_TRACE("required and optional terms");
    auto filter = ParseQuery("+topic:database content:index");
    ASSERT_NE(nullptr, filter);
    EXPECT_LT(reached(*filter, true), reached(*filter, false));
  }

  {
    SCOPED_TRACE("required term and a rare optional term");
    auto filter = ParseQuery("+topic:database content:lookup");
    ASSERT_NE(nullptr, filter);
    EXPECT_LT(reached(*filter, true) * 10, reached(*filter, false));
  }
}

// A query that takes the best of its terms rather than adding them up must be
// scored that way whether or not it prunes. `maxscore` bounds a sum,
// so it cannot serve a `Max` query: with `index` and `search` in the same
// documents, summing scores both differently and higher than taking the best.
TEST_P(ScorePruneScoringTestCase, MaxMergePrunedVsBaseline) {
  auto scorer = irs::BM25{irs::BM25::K(), irs::BM25::B()};
  auto reader = CreateLargeIndex(scorer, 10);

  irs::BooleanFilter filter;
  filter.SetMergeType(irs::ScoreMergeType::Max);
  filter.Add(
    irs::TermClause{
      .field = ColumnIdFor("content"),
      .term =
        irs::bstring{irs::ViewCast<irs::byte_type>(std::string_view{"index"})},
    },
    irs::Occur::Should);
  filter.Add(
    irs::TermClause{
      .field = ColumnIdFor("content"),
      .term =
        irs::bstring{irs::ViewCast<irs::byte_type>(std::string_view{"search"})},
    },
    irs::Occur::Should);
  filter.SetMinShouldMatch(1);

  ComparePrunedVsBaseline(reader, filter, scorer, 10);
}

// BM25 single-term, 4200 docs (~840 matching "search" = ~6 blocks)
TEST_P(ScorePruneScoringTestCase, Bm25PrunedVsBaseline) {
  auto scorer = irs::BM25{irs::BM25::K(), irs::BM25::B()};
  auto reader = CreateLargeIndex(scorer, 10);

  auto filter = ParseQuery("topic:search");
  ASSERT_NE(nullptr, filter);

  ComparePrunedVsBaseline(reader, *filter, scorer, 15);
}

TEST_P(ScorePruneScoringTestCase,
       Bm25LaterSegmentShortListScoresItsCandidates) {
  auto scorer = irs::BM25{irs::BM25::K(), irs::BM25::B()};
  tests::IndexOptions opts;
  opts.scorer = &scorer;
  auto writer = open_writer(tests::kOmCreate, std::move(opts));
  const auto add = [&](std::string_view text, size_t count) {
    for (size_t i = 0; i != count; ++i) {
      tests::Document doc;
      doc.insert(
        std::make_shared<TokenizedField>(ColumnIdFor("content"), text));
      ASSERT_TRUE(Insert(writer, doc.indexed.begin(), doc.indexed.end()));
    }
  };
  add("a x x x x", 100);
  add("x x x x x", 1890);
  add("t", 10);
  dir().Commit(writer);
  add("a t", 10);
  add("x x x x x", 490);
  dir().Commit(writer);
  auto reader = dir().Read();
  ASSERT_EQ(2, reader.size());

  auto filter = ParseQuery("content:a content:t");
  ASSERT_NE(nullptr, filter);

  ComparePrunedVsBaseline(reader, *filter, scorer, 10);
}

TEST_P(ScorePruneScoringTestCase, Bm25RequiredOptionalPrunedVsBaseline) {
  auto scorer = irs::BM25{irs::BM25::K(), irs::BM25::B()};
  auto reader = CreateLargeIndex(scorer, 10);

  for (const auto* query :
       {"+topic:database content:index", "+topic:search content:index",
        "+topic:database content:index content:search topic:search",
        "+topic:database content:lookup",
        "+topic:database content:lookup content:index",
        "+topic:physics content:quantum content:lookup content:relativity"}) {
    SCOPED_TRACE(query);
    auto filter = ParseQuery(query);
    ASSERT_NE(nullptr, filter);
    for (const size_t k : {1, 10, 100}) {
      ComparePrunedVsBaseline(reader, *filter, scorer, k);
    }
  }
}

TEST_P(ScorePruneScoringTestCase, ShortListNonEssentialFromTheFirstWindow) {
  auto scorer = irs::BM25{irs::BM25::K(), irs::BM25::B()};
  tests::IndexOptions opts;
  opts.scorer = &scorer;
  auto writer = open_writer(tests::kOmCreate, std::move(opts));
  auto& index_ref = const_cast<tests::index_t&>(index());
  constexpr ContentDocs kFirst[] = {
    {"alpha f f f f f f f f f", 1000},
    {"beta f f f f f f f f f", 5000},
  };
  constexpr ContentDocs kSecond[] = {
    {"alpha alpha alpha f f", 300},
    {"alpha alpha alpha beta f", 50},
    {"beta f f f f f f f f f", 100},
  };
  for (const auto segment : {std::span<const ContentDocs>{kFirst},
                             std::span<const ContentDocs>{kSecond}}) {
    const auto json = ContentJson(segment);
    tests::JsonDocGenerator gen(json.c_str(), &ScorePruneFieldFactory);
    index_ref.emplace_back();
    write_segment(writer, index_ref.back(), gen);
    dir().Commit(writer);
  }
  auto reader = dir().Read();
  ASSERT_EQ(2, reader.size());

  auto filter = ParseQuery("content:beta content:alpha");
  ASSERT_NE(nullptr, filter);
  ComparePrunedVsBaseline(reader, *filter, scorer, 10);
}

TEST_P(ScorePruneScoringTestCase, ScoredRunPastAGapMatchesAContiguousRun) {
  auto scorer = irs::BM25{irs::BM25::K(), irs::BM25::B()};
  tests::IndexOptions opts;
  opts.scorer = &scorer;
  auto writer = open_writer(tests::kOmCreate, std::move(opts));
  constexpr std::string_view kTexts[] = {
    "alpha beta gamma f",
    "alpha beta f f",
    "gamma delta f f f",
    "delta f f f f",
  };
  std::vector<std::string> texts;
  for (size_t i = 0; i != 3 * irs::detail::kWindowDocs; ++i) {
    auto& text = texts.emplace_back(kTexts[i % std::size(kTexts)]);
    if (i % 32 == 0) {
      text += " s1 s2 s3";
    } else if (i % 32 == 16) {
      text += " s1 s2";
    } else if (i % 64 == 8) {
      text += " s4";
    }
  }
  std::vector<ContentDocs> groups;
  for (const auto& text : texts) {
    groups.emplace_back(text, 1);
  }
  const auto json = ContentJson(groups);
  tests::JsonDocGenerator gen(json.c_str(), &ScorePruneFieldFactory);
  auto& index_ref = const_cast<tests::index_t&>(index());
  index_ref.emplace_back();
  write_segment(writer, index_ref.back(), gen);
  dir().Commit(writer);
  auto reader = dir().Read();
  ASSERT_EQ(1, reader.size());

  constexpr auto kMin = irs::doc_limits::kMin;
  const auto end = kMin + static_cast<irs::doc_id_t>(reader[0].Docs());
  const DocRange whole[] = {{kMin, end}};
  const DocRange gapped[] = {{kMin, kMin + 100}, {kMin + 300, end}};
  using Terms = std::array<std::string_view, 4>;
  for (const auto& terms : {Terms{"alpha", "beta", "gamma", "delta"},
                            Terms{"s1", "s2", "s3", "s4"}}) {
    for (const uint32_t min_match : {1, 2, 3}) {
      SCOPED_TRACE(testing::Message()
                   << terms[0] << " min_match=" << min_match);
      auto root = std::make_unique<irs::BooleanFilter>();
      for (const auto term : terms) {
        root->Add(
          irs::TermClause{
            .field = kContentId,
            .term = irs::bstring{irs::ViewCast<irs::byte_type>(term)},
          },
          irs::Occur::Should);
      }
      root->SetMinShouldMatch(min_match);
      irs::Filter::ptr filter = std::move(root);
      irs::Optimize(filter);

      irs::StatsArena stats{duckdb::Allocator::DefaultAllocator()};
      const auto queries = PrepareScored(reader, *filter, scorer, stats);
      ASSERT_NE(nullptr, queries[0]);
      const auto expected = ScoresOverRanges(*queries[0], scorer, whole, end);
      const auto actual = ScoresOverRanges(*queries[0], scorer, gapped, end);
      size_t wrong = 0;
      irs::doc_id_t first = 0;
      for (auto doc = gapped[1].begin; doc != end; ++doc) {
        if (expected[doc] != actual[doc] && wrong++ == 0) {
          first = doc;
        }
      }
      EXPECT_EQ(0, wrong) << "first at doc " << first << ": " << expected[first]
                          << " expected, " << actual[first] << " returned";
    }
  }
}

// BM25 with small k=3, 4200 docs (~2100 matching "tech" = ~16 blocks)
TEST_P(ScorePruneScoringTestCase, ScorePruneSmallK) {
  auto scorer = irs::BM25{irs::BM25::K(), irs::BM25::B()};
  auto reader = CreateLargeIndex(scorer, 10);

  auto filter = ParseQuery("category:tech");
  ASSERT_NE(nullptr, filter);

  ComparePrunedVsBaseline(reader, *filter, scorer, 3);
}

// Score pruning with k larger than matches -- no pruning expected
TEST_P(ScorePruneScoringTestCase, ScorePruneLargeK) {
  auto scorer = irs::TFIDF{true};
  auto reader = CreateLargeIndex(scorer);

  auto filter = ParseQuery("topic:chemistry");
  ASSERT_NE(nullptr, filter);

  ComparePrunedVsBaseline(reader, *filter, scorer, 1000);
}

// BM15 (b=0), 4200 docs (~850 matching "physics" = ~6 blocks)
TEST_P(ScorePruneScoringTestCase, ScorePruneBm15) {
  auto scorer = irs::BM25{irs::BM25::K(), 0.0f};
  auto reader = CreateLargeIndex(scorer, 10);

  auto filter = ParseQuery("topic:physics");
  ASSERT_NE(nullptr, filter);

  ComparePrunedVsBaseline(reader, *filter, scorer, 10);
}

// k=1 -- aggressive threshold, 4200 docs
TEST_P(ScorePruneScoringTestCase, ScorePruneKOne) {
  auto scorer = irs::BM25{irs::BM25::K(), irs::BM25::B()};
  auto reader = CreateLargeIndex(scorer, 10);

  auto filter = ParseQuery("category:tech");
  ASSERT_NE(nullptr, filter);

  ComparePrunedVsBaseline(reader, *filter, scorer, 1);
}

// Multi-segment TFIDF, 3 segments x 1400 docs each
TEST_P(ScorePruneScoringTestCase, ScorePruneMultisegTfidf) {
  auto scorer = irs::TFIDF{true};
  auto reader = CreateMultiSegmentIndex(scorer, 10);
  ASSERT_EQ(3, reader.size());

  auto filter = ParseQuery("topic:database");
  ASSERT_NE(nullptr, filter);

  ComparePrunedVsBaseline(reader, *filter, scorer, 15);
}

// Multi-segment BM25, 3 segments x 1400 docs each
TEST_P(ScorePruneScoringTestCase, ScorePruneMultisegBm25) {
  auto scorer = irs::BM25{irs::BM25::K(), irs::BM25::B()};
  auto reader = CreateMultiSegmentIndex(scorer, 10);
  ASSERT_EQ(3, reader.size());

  auto filter = ParseQuery("topic:search");
  ASSERT_NE(nullptr, filter);

  ComparePrunedVsBaseline(reader, *filter, scorer, 20);
}

// Score pruning with empty result set
TEST_P(ScorePruneScoringTestCase, ScorePruneEmptyResults) {
  auto scorer = irs::TFIDF{true};
  auto reader = CreateLargeIndex(scorer);

  auto filter = ParseQuery("topic:xyznonexistent123");
  ASSERT_NE(nullptr, filter);

  constexpr size_t kTopK = 10;
  std::vector<irs::ScoreDoc> hits(kTopK);

  size_t count =
    irs::ExecuteTopK(reader, *filter, scorer, kTopK, true, std::span{hits});
  ASSERT_EQ(0, count);
}

// Verify score pruning returns valid results with correct scores
TEST_P(ScorePruneScoringTestCase, ScorePruneResultValues) {
  auto scorer = irs::BM25{irs::BM25::K(), irs::BM25::B()};
  auto reader = CreateLargeIndex(scorer, 10);
  ASSERT_EQ(1, reader.size());

  auto filter = ParseQuery("topic:database");
  ASSERT_NE(nullptr, filter);

  constexpr size_t kTopK = 10;
  std::vector<irs::ScoreDoc> hits(kTopK);

  size_t count =
    irs::ExecuteTopK(reader, *filter, scorer, kTopK, true, std::span{hits});
  ASSERT_GT(count, 0);
  auto result_count = std::min(count, kTopK);

  VerifyScoresAndDocs(hits, result_count);
}

// Multi-segment score pruning with result value verification
TEST_P(ScorePruneScoringTestCase, ScorePruneMultisegResultValues) {
  auto scorer = irs::TFIDF{true};
  auto reader = CreateMultiSegmentIndex(scorer, 10);
  ASSERT_EQ(3, reader.size());

  auto filter = ParseQuery("topic:physics");
  ASSERT_NE(nullptr, filter);

  constexpr size_t kTopK = 10;
  std::vector<irs::ScoreDoc> hits(kTopK);

  size_t count =
    irs::ExecuteTopK(reader, *filter, scorer, kTopK, true, std::span{hits});
  ASSERT_GT(count, 0);
  auto result_count = std::min(count, kTopK);

  VerifyScoresAndDocs(hits, result_count);
}

static constexpr auto kTestDirs = tests::kDirParams;

INSTANTIATE_TEST_SUITE_P(ScorePruneScoringTest, ScorePruneScoringTestCase,
                         ::testing::Combine(::testing::ValuesIn(kTestDirs)),
                         ScorePruneScoringTestCase::to_string);

}  // namespace

// The property every score bound rests on: the (freq, norm) pair a block stores
// must score at least as high as every document in that block. If it scores
// lower, `IsLessThanUpperBound` skips blocks that still hold qualifying rows
// and they vanish from the results. The end-to-end oracles observe that
// indirectly; this drives the producer and the scorer directly, over pairs
// chosen to stress the encoding -- notably documents whose length is below the
// block's maximum frequency, where the stored norm gets clamped up to the
// frequency because it is written as a delta above it.
namespace {

struct BoundAttrs final : irs::AttributeProvider {
  irs::Attribute* GetMutable(irs::TypeInfo::type_id id) noexcept final {
    if (irs::Type<irs::FreqBlockAttr>::id() == id) {
      return &freq_block;
    }
    if (irs::Type<irs::Norm>::id() == id) {
      return &norm;
    }
    return nullptr;
  }

  uint32_t freq{};
  irs::FreqBlockAttr freq_block{.value = &freq};
  irs::Norm norm;
};

struct Pair {
  uint32_t tf;
  uint32_t dl;
};

// One block's worth of documents, mixing very short postings with high
// frequencies so that min(dl) lands below max(tf).
constexpr Pair kBlock[]{{1, 1},   {30, 31},  {1, 201}, {12, 15},
                        {2, 2},   {25, 126}, {1, 4},   {7, 9},
                        {40, 40}, {3, 300},  {18, 20}, {5, 5}};

template<typename Scorer>
irs::bstring MakeStats(const Scorer& scorer) {
  irs::FieldCollector field;
  field.docs_with_field = 4096;
  field.total_term_freq = 65536;
  irs::TermCollector term;
  term.docs_with_term = 512;
  term.total_term_freq = 2048;

  irs::bstring stats(scorer.stats_size(), 0);
  irs::StatsArena arena{duckdb::Allocator::DefaultAllocator()};
  scorer.collect(stats.data(), &field, &term, arena);
  return stats;
}

template<typename Scorer>
irs::score_t ScoreAt(const Scorer& scorer, const irs::byte_type* stats,
                     BoundAttrs& attrs, uint32_t tf, uint32_t dl) {
  attrs.freq = tf;
  attrs.norm.value = dl;
  const auto& segment = irs::SegmentView::Empty();
  irs::ColumnArgsFetcher fetcher;
  auto fn = scorer.PrepareScorer({.segment = segment,
                                  .field = {},
                                  .doc_attrs = attrs,
                                  .fetcher = fetcher,
                                  .stats = stats,
                                  .boost = irs::kNoBoost});
  irs::score_t value{};
  fn.Score(&value, 1);
  return value;
}

// Drive the producer exactly as ScoreBoundWriterImpl does: fold every document
// of the block into one entry.
template<uint32_t Tag>
typename irs::FreqNormProducer<Tag>::Entry FoldBlock() {
  irs::FreqNormProducer<Tag> producer;
  typename irs::FreqNormProducer<Tag>::Entry bound{};
  for (const auto& [tf, dl] : kBlock) {
    typename irs::FreqNormProducer<Tag>::Entry doc{};
    doc.freq = tf;
    if constexpr (requires { doc.norm = dl; }) {
      doc.norm = dl;
    }
    producer.Produce(doc, bound);
  }
  return bound;
}

template<uint32_t Tag, typename Scorer>
void AssertBoundDominates(const Scorer& scorer, std::string_view name) {
  SCOPED_TRACE(name);
  const auto stats = MakeStats(scorer);
  BoundAttrs attrs;

  const auto bound = FoldBlock<Tag>();
  const uint32_t bound_dl = [&] {
    if constexpr (requires { static_cast<uint32_t>(bound.norm); }) {
      return static_cast<uint32_t>(bound.norm);
    } else {
      return uint32_t{1};
    }
  }();

  const auto bound_score =
    ScoreAt(scorer, stats.c_str(), attrs, bound.freq, bound_dl);
  auto lowest = std::numeric_limits<irs::score_t>::max();
  auto highest = std::numeric_limits<irs::score_t>::lowest();
  for (const auto& [tf, dl] : kBlock) {
    const auto doc_score = ScoreAt(scorer, stats.c_str(), attrs, tf, dl);
    lowest = std::min(lowest, doc_score);
    highest = std::max(highest, doc_score);
    EXPECT_GE(bound_score, doc_score)
      << "bound (tf=" << bound.freq << ", dl=" << bound_dl
      << ") scores below document (tf=" << tf << ", dl=" << dl << ")";
  }
  // Guard the guard: a block whose documents all score alike would satisfy the
  // comparison above no matter what the producer chose.
  EXPECT_LT(lowest, highest);
}

}  // namespace

TEST(score_bound_dominance_test, bound_scores_at_least_every_document) {
  AssertBoundDominates<irs::kScoreBoundMaxFreq>(irs::RawTF{}, "raw_tf");
  AssertBoundDominates<irs::kScoreBoundDivNorm>(irs::LMJelinekMercer{0.7f},
                                                "lm_jelinek_mercer");
  AssertBoundDominates<irs::kScoreBoundMinNorm>(irs::LMDirichlet{2000.f},
                                                "lm_dirichlet");
  AssertBoundDominates<irs::kScoreBoundMinNorm>(
    irs::DFI{irs::DFIMeasure::Standardized}, "dfi_standardized");
  AssertBoundDominates<irs::kScoreBoundMinNorm>(
    irs::DFI{irs::DFIMeasure::Saturated}, "dfi_saturated");
  AssertBoundDominates<irs::kScoreBoundMinNorm>(
    irs::DFI{irs::DFIMeasure::ChiSquared}, "dfi_chi_squared");
  AssertBoundDominates<irs::kScoreBoundDivNorm>(irs::TFIDF{true},
                                                "tfidf_with_norms");
  AssertBoundDominates<irs::kScoreBoundMaxFreq>(irs::TFIDF{false},
                                                "tfidf_plain");
}
