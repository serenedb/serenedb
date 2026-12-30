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
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>

#include <atomic>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "iresearch/io/buffer/memory_budget.hpp"
#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/io/files/page_residency.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/search/bitset/fold_reach.hpp"
#include "iresearch/search/count/root.hpp"
#include "iresearch/search/filters/boolean.hpp"
#include "iresearch/search/filters/levenshtein.hpp"
#include "iresearch/search/filters/phrase.hpp"
#include "iresearch/search/filters/prefix.hpp"
#include "iresearch/search/filters/rules/optimizer.hpp"
#include "iresearch/search/filters/term.hpp"
#include "iresearch/search/match/phrase_hits.hpp"
#include "iresearch/search/queries/phrase.hpp"
#include "iresearch/search/scorers/bm25.hpp"
#include "iresearch/search/scorers/constant_score.hpp"
#include "iresearch/search/scorers/raw_tf.hpp"
#include "iresearch/search/scorers/stats_arena.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "tests/iresearch/scripted_file_system.hpp"
#include "tests/iresearch/search/match/phrase_families.hpp"
#include "tests/iresearch/search/match/phrase_index.hpp"
#include "tests/iresearch/tests_param.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using tests::Bytes;
using tests::kField;
using tests::PositionalIndex;
using tests::TopOf;

constexpr auto kOpen = irs::pos_limits::kOpenGap;

struct Slot {
  std::string_view kind;
  irs::PosAttr::value_t offs_min = 1;
  irs::PosAttr::value_t offs_max = 1;
};

struct Phrase {
  std::vector<Slot> slots;
  irs::PosAttr::value_t slop = 0;
};

const Phrase kPhrases[] = {
  {{{"a"}}},
  {{{"a"}, {"b"}}},
  {{{"b"}, {"a"}}},
  {{{"a"}, {"a"}}},
  {{{"a"}, {"x"}, {"b"}}},
  {{{"b"}, {"a"}, {"b"}}},
  {{{"x"}, {"a", 3, 3}}},
  {{{"a"}, {"b", 1, 3}}},
  {{{"b"}, {"a", 2, 4}, {"b", 1, 2}}},
  {{{"a"}, {"x", 1, 3}, {"b", 1, 2}}},
  {{{"x"}, {"a", 1, 5}}},
  {{{"a"}, {"b"}}, 1},
  {{{"a"}, {"a"}}, 1},
  {{{"a"}, {"x"}}, 2},
  {{{"b"}, {"x"}, {"a"}}, 4},
  {{{"a"}, {"b", 1, kOpen}}},
  {{{"a"}, {"a", 1, kOpen}}},
  {{{"x"}, {"a", 2, kOpen}}},
  {{{"a"}, {"x", 1, kOpen}, {"b", 3, kOpen}}},
  {{{"a"}, {"b"}, {"a", 1, kOpen}}},
  {{{"a"}, {"b"}, {"a", 1, 3}, {"b", 1, 2}}},
  {{{"b"}, {"a", 1, 3}, {"b"}, {"a", 1, kOpen}}},
};

std::string Describe(const Phrase& phrase) {
  std::string out;
  for (const auto& slot : phrase.slots) {
    absl::StrAppend(&out, slot.kind, "[", slot.offs_min, ",", slot.offs_max,
                    "] ");
  }
  return absl::StrCat(out, "slop ", phrase.slop);
}

bool HasGapRange(const Phrase& phrase) {
  return absl::c_any_of(phrase.slots, [](const Slot& slot) {
    return slot.offs_min != slot.offs_max && slot.offs_max != kOpen;
  });
}

template<typename Part>
irs::Filter::ptr PhraseOf(const Phrase& phrase) {
  auto filter = std::make_unique<irs::ByPhrase>();
  *filter->mutable_field_id() = kField;
  auto& options = *filter->mutable_options();
  for (const auto& slot : phrase.slots) {
    options.push_back<Part>(slot.offs_min, slot.offs_max).term =
      Bytes(slot.kind);
  }
  options.set_slop(phrase.slop);
  return filter;
}

template<typename Part>
irs::Filter::ptr Beside(const Phrase& phrase, std::string_view word,
                        irs::Occur occur) {
  auto filter = std::make_unique<irs::BooleanFilter>();
  filter->Add(PhraseOf<Part>(phrase), occur);
  filter->Add(
    irs::TermClause{.field = kField, .term = irs::bstring{Bytes(word)}}, occur);
  if (occur == irs::Occur::Should) {
    filter->SetMinShouldMatch(1);
  }
  irs::Filter::ptr root = std::move(filter);
  irs::Optimize(root);
  return root;
}

constexpr tests::DirParam kStore{"sim", &tests::ObjectStoreDirectory};

struct Shape {
  size_t docs;
  uint32_t words;
  bool reads_once;
  tests::DirParam dir = tests::kMemoryDirParam;
};

std::vector<std::string> Corpus(const Shape& shape) {
  std::mt19937 rng{20261223};
  const auto word = [&](std::string_view kind) {
    return absl::StrCat(kind, rng() % (rng() % 2 == 0 ? 4 : shape.words));
  };
  std::vector<std::string> docs(shape.docs);
  for (size_t i = 0; i != docs.size(); ++i) {
    std::vector<std::string> words(1 + rng() % 12);
    for (auto& each : words) {
      const auto kind = rng() % 5;
      each = kind < 2 ? word("a") : kind < 4 ? word("b") : "x";
    }
    if (i % 1000 < 100) {
      words.push_back(absl::StrCat("arun", i / 1000));
      words.push_back("b0");
    }
    docs[i] = absl::StrJoin(words, " ");
  }
  return docs;
}

std::vector<std::string> KindsOf(std::span<const std::string> docs,
                                 std::string_view kinds = "abx") {
  std::vector<std::string> out;
  out.reserve(docs.size());
  for (const auto& doc : docs) {
    std::vector<std::string_view> words = absl::StrSplit(doc, ' ');
    for (auto& word : words) {
      if (kinds.contains(word.front())) {
        word = word.substr(0, 1);
      }
    }
    out.push_back(absl::StrJoin(words, " "));
  }
  return out;
}

class WidePhraseTest : public ::testing::TestWithParam<Shape> {
 protected:
  PositionalIndex Index(std::span<const std::string> docs,
                        const irs::Scorer& scorer) const {
    return {docs, scorer, GetParam().dir.factory(nullptr)};
  }

  void ExpectReadsOnce(const irs::Filter& filter,
                       const PositionalIndex& index) const {
    const tests::PreparedFilter prepared{filter, index.Reader()};
    ASSERT_EQ(1, prepared.size());
    const auto& query =
      irs::utils::downCast<irs::VariadicPhraseQuery>(*prepared.Query(0));
    const irs::detail::FoldReachScope part{1};
    for (const uint32_t interrogations : {0U, query.Segment().Docs()}) {
      EXPECT_EQ(GetParam().reads_once,
                irs::detail::ReadsOnce(query, interrogations));
    }
  }

  const std::vector<std::string> _docs = Corpus(GetParam());
};

TEST_P(WidePhraseTest, matches_the_phrase_over_word_kinds) {
  using Collect = PositionalIndex::Collect;
  const irs::RawTF freq;
  const irs::ConstantScore constant;
  const auto words = Index(_docs, freq);
  const auto kinds = Index(KindsOf(_docs), freq);
  for (const auto& phrase : kPhrases) {
    SCOPED_TRACE(Describe(phrase));
    const auto wide = PhraseOf<irs::ByPrefixOptions>(phrase);
    const auto narrow = PhraseOf<irs::ByTermOptions>(phrase);
    ExpectReadsOnce(*wide, words);
    const auto expect_same = [&](const irs::Scorer& scorer, Collect collect) {
      const auto expected = kinds.Run(*narrow, scorer, collect);
      EXPECT_NE(0, expected.count);
      tests::ExpectFamilies(expected, expected);
      tests::ExpectFamilies(expected, words.Run(*wide, scorer, collect));
    };
    expect_same(freq, Collect::Single);
    expect_same(constant, Collect::Single);
    expect_same(freq, Collect::NoCollector);
  }
}

TEST_P(WidePhraseTest, materialized_hits_respect_the_query_budget) {
  const irs::RawTF scorer;
  const auto index = Index(_docs, scorer);
  const auto filter = PhraseOf<irs::ByPrefixOptions>({{{"a"}, {"b"}}});
  duckdb::SharedBudget budget{duckdb::BufferPool::Get().Root(),
                              duckdb::SharedBudget::kUnlimited};
  duckdb::Allocator allocator{&budget};
  irs::StatsArena stats{allocator};
  irs::PreparedCollector collector{*filter, scorer, stats, 1};
  ASSERT_EQ(1, index.Reader().size());
  const auto prepared = filter->PrepareSegment(
    index.Reader()[0], {.collector = collector.Get(), .memory = allocator});
  collector.Finish();
  const auto& query = irs::utils::downCast<irs::VariadicPhraseQuery>(*prepared);
  const auto before = budget.Used();
  auto hits = irs::detail::ReadPhrase(query);
  ASSERT_GT(hits.docs.size(), 1);
  const auto bytes = hits.docs.capacity() * sizeof(irs::doc_id_t) +
                     hits.freqs.capacity() * sizeof(uint32_t) +
                     hits.scales.capacity() * sizeof(irs::score_t);
  EXPECT_EQ(before + bytes, budget.Used());
  hits = {};
  EXPECT_EQ(before, budget.Used());
  budget.SetLimit(before);
  EXPECT_THROW(irs::detail::ReadPhrase(query), duckdb::OutOfMemoryException);
  EXPECT_EQ(before, budget.Used());
}

TEST_P(WidePhraseTest, words_keep_their_boosts) {
  const irs::RawTF scorer;
  const auto words = Index(_docs, scorer);
  const auto kinds = Index(KindsOf(_docs, "a"), scorer);
  const auto beside_boosted = []<typename Part>(const Slot& last,
                                                irs::PosAttr::value_t slop) {
    irs::Filter::ptr phrase = PhraseOf<Part>({{{"a"}}, slop});
    auto& boosted =
      irs::utils::downCast<irs::ByPhrase>(*phrase)
        .mutable_options()
        ->push_back<irs::ByEditDistanceOptions>(last.offs_min, last.offs_max);
    boosted.prefix = Bytes(last.kind);
    boosted.term = Bytes("0");
    boosted.max_distance = 1;
    irs::Optimize(phrase);
    return phrase;
  };
  const auto expect_same = [&](const Slot& last, irs::PosAttr::value_t slop) {
    SCOPED_TRACE(Describe({{{"a"}, last}, slop}));
    const auto wide =
      beside_boosted.operator()<irs::ByPrefixOptions>(last, slop);
    const tests::PreparedFilter prepared{*wide, words.Reader(), &scorer};
    ASSERT_EQ(1, prepared.size());
    const auto& query =
      irs::utils::downCast<irs::VariadicPhraseQuery>(*prepared.Query(0));
    EXPECT_FALSE(query.state.boosts.empty());
    EXPECT_FALSE(irs::detail::ReadsOnce(query, 0));
    const auto expected = kinds.Run(
      *beside_boosted.operator()<irs::ByTermOptions>(last, slop), scorer);
    EXPECT_NE(0, expected.count);
    tests::ExpectFamilies(expected, words.Run(*wide, scorer));
  };
  expect_same({"b"}, 0);
  expect_same({"b", 1, 3}, 0);
  expect_same({"b"}, 2);
  expect_same({"b", 1, kOpen}, 0);
}

TEST_P(WidePhraseTest, pruned_top_matches_full_top) {
  const auto expect_same = [](const PositionalIndex& index,
                              const irs::Scorer& scorer,
                              const irs::Filter& filter, bool exact) {
    const auto full = TopOf(index, filter, scorer, false);
    const auto pruned = TopOf(index, filter, scorer, true);
    ASSERT_EQ(tests::kTop, full.scores.size());
    ASSERT_EQ(full.scores.size(), pruned.scores.size());
    for (size_t i = 0; i != full.scores.size(); ++i) {
      if (exact) {
        EXPECT_FLOAT_EQ(full.scores[i], pruned.scores[i]) << i;
      } else {
        EXPECT_LE(pruned.scores[i], full.scores[i]) << i;
      }
    }
    EXPECT_LE(pruned.reached, full.reached);
  };
  const auto expect_all_same = [&]<typename Part>(
                                 std::span<const std::string> docs,
                                 std::string_view word, bool reads_once) {
    for (const auto b : {irs::BM25::B(), irs::score_t{0}}) {
      SCOPED_TRACE(b);
      const irs::BM25 scorer{irs::BM25::K(), b};
      const auto index = Index(docs, scorer);
      for (const auto& phrase : kPhrases) {
        SCOPED_TRACE(Describe(phrase));
        const bool exact = reads_once || !HasGapRange(phrase);
        expect_same(index, scorer, *PhraseOf<Part>(phrase), exact);
        for (const auto occur : {irs::Occur::Should, irs::Occur::Must}) {
          expect_same(index, scorer, *Beside<Part>(phrase, "x", occur), exact);
        }
        expect_same(index, scorer,
                    *Beside<Part>(phrase, word, irs::Occur::Must), exact);
      }
    }
  };
  expect_all_same.operator()<irs::ByPrefixOptions>(_docs, "b0",
                                                   GetParam().reads_once);
  expect_all_same.operator()<irs::ByTermOptions>(KindsOf(_docs), "b", false);
}

TEST_P(WidePhraseTest, threads_share_one_query) {
  const irs::RawTF scorer;
  const auto index = Index(_docs, scorer);
  constexpr irs::doc_id_t kThreads = 4;
  for (const auto& phrase : kPhrases) {
    SCOPED_TRACE(Describe(phrase));
    const auto filter = PhraseOf<irs::ByPrefixOptions>(phrase);
    const tests::PreparedFilter prepared{*filter, index.Reader()};
    ASSERT_EQ(1, prepared.size());
    const auto end = static_cast<irs::doc_id_t>(_docs.size());
    std::atomic_uint64_t count = 0;
    {
      std::vector<std::jthread> threads;
      for (irs::doc_id_t i = 0; i != kThreads; ++i) {
        threads.emplace_back([&, i] {
          count += prepared.Query(0)->PlanCount({})->Run(
            end / kThreads * i,
            i + 1 == kThreads ? end : end / kThreads * (i + 1));
        });
      }
    }
    EXPECT_EQ(prepared.Query(0)->PlanCount({})->Run(irs::doc_limits::kMin, end),
              count);
  }
}

class ColdPhraseTest : public TestBase {};

TEST_F(ColdPhraseTest, reads_what_is_not_in_memory) {
  const irs::RawTF scorer;
  auto& cache = irs::Runtime::Get().FileCache();
  const auto expect_same =
    [&]<typename Part>(std::span<const std::string> docs) {
      const PositionalIndex warm{docs, scorer};
      for (const auto& dir :
           {tests::DirParam{"scripted", &tests::ScriptedDirectory}, kStore}) {
        SCOPED_TRACE(dir.name);
        const PositionalIndex cold{docs, scorer, dir.factory(this)};
        for (const auto& phrase : kPhrases) {
          SCOPED_TRACE(Describe(phrase));
          const auto filter = PhraseOf<Part>(phrase);
          const auto expected = warm.Run(*filter, scorer);
          tests::DropScriptedMappings();
          cache.SetEnabled(false);
          cache.SetEnabled(true);
          duckdb::PageResidency::Invalidate();
          tests::ExpectFamilies(expected, cold.Run(*filter, scorer));
        }
      }
    };
  const auto docs = Corpus({.docs = 3000, .words = 20000, .reads_once = true});
  expect_same.operator()<irs::ByPrefixOptions>(docs);
  expect_same.operator()<irs::ByTermOptions>(KindsOf(docs));
}

INSTANTIATE_TEST_SUITE_P(
  Shapes, WidePhraseTest,
  ::testing::Values(
    Shape{.docs = 3000, .words = 20000, .reads_once = true},
    Shape{.docs = 3000, .words = 40, .reads_once = false},
    Shape{.docs = 3000, .words = 20000, .reads_once = true, .dir = kStore},
    Shape{.docs = 3000, .words = 40, .reads_once = false, .dir = kStore}));

}  // namespace
