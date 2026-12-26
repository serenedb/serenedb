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
#include <iresearch/common/page_residency.hpp>
#include <iresearch/search/count/root.hpp>
#include <iresearch/search/detail/fold_reach.hpp>
#include <iresearch/search/detail/phrase_hits.hpp>
#include <iresearch/search/filters/boolean_filter.hpp>
#include <iresearch/search/filters/filter_optimizer.hpp>
#include <iresearch/search/filters/phrase_filter.hpp>
#include <iresearch/search/filters/prefix_filter.hpp>
#include <iresearch/search/filters/term_filter.hpp>
#include <iresearch/search/queries/phrase_query.hpp>
#include <iresearch/search/scorers/bm25.hpp>
#include <iresearch/search/scorers/raw_tf.hpp>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "phrase_families.hpp"
#include "phrase_index.hpp"
#include "scripted_file_system.hpp"
#include "tests_param.hpp"
#include "tests_shared.hpp"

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
  {{{"x"}, {"a", 3, 3}}},
  {{{"a"}, {"b", 1, 3}}},
  {{{"b"}, {"a", 2, 4}, {"b", 1, 2}}},
  {{{"x"}, {"a", 1, 5}}},
  {{{"a"}, {"b"}}, 1},
  {{{"a"}, {"x"}}, 2},
  {{{"b"}, {"x"}, {"a"}}, 4},
  {{{"a"}, {"b", 1, kOpen}}},
  {{{"x"}, {"a", 2, kOpen}}},
  {{{"a"}, {"x", 1, kOpen}, {"b", 3, kOpen}}},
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

irs::Filter::ptr Beside(const Phrase& phrase, std::string_view word,
                        irs::Occur occur) {
  auto filter = std::make_unique<irs::BooleanFilter>();
  filter->Add(PhraseOf<irs::ByPrefixOptions>(phrase), occur);
  filter->Add(
    irs::TermClause{.field = kField, .term = irs::bstring{Bytes(word)}}, occur);
  if (occur == irs::Occur::Should) {
    filter->SetMinShouldMatch(1);
  }
  irs::Filter::ptr root = std::move(filter);
  irs::Optimize(root);
  return root;
}

struct Shape {
  size_t docs;
  uint32_t words;
  bool reads_once;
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

std::vector<std::string> KindsOf(std::span<const std::string> docs) {
  std::vector<std::string> out;
  out.reserve(docs.size());
  for (const auto& doc : docs) {
    std::vector<std::string_view> words = absl::StrSplit(doc, ' ');
    for (auto& word : words) {
      word = word.substr(0, 1);
    }
    out.push_back(absl::StrJoin(words, " "));
  }
  return out;
}

class WidePhraseTest : public ::testing::TestWithParam<Shape> {
 protected:
  void ExpectReadsOnce(const irs::Filter& filter,
                       const PositionalIndex& index) const {
    const tests::PreparedFilter prepared{filter, index.Reader()};
    ASSERT_EQ(1, prepared.size());
    const auto& query =
      irs::utils::downCast<irs::VariadicPhraseQuery>(*prepared.Query(0));
    const bool many_lists = query.Leaves() > 3000;
    EXPECT_EQ(GetParam().reads_once, irs::detail::ReadsOnce(query, 0));
    EXPECT_EQ(many_lists, irs::detail::ReadsOnce(query, 1));
    const irs::detail::FoldReachScope part{1};
    EXPECT_EQ(many_lists, irs::detail::ReadsOnce(query, 1));
    EXPECT_TRUE(irs::detail::ReadsOnce(query, query.Segment().Docs()));
  }

  const std::vector<std::string> _docs = Corpus(GetParam());
};

TEST_P(WidePhraseTest, matches_the_phrase_over_word_kinds) {
  const irs::RawTF scorer;
  const PositionalIndex words{_docs, scorer};
  const PositionalIndex kinds{KindsOf(_docs), scorer};
  for (const auto& phrase : kPhrases) {
    SCOPED_TRACE(Describe(phrase));
    const auto wide = PhraseOf<irs::ByPrefixOptions>(phrase);
    ExpectReadsOnce(*wide, words);
    const auto expected =
      kinds.Run(*PhraseOf<irs::ByTermOptions>(phrase), scorer);
    EXPECT_NE(0, expected.count);
    tests::ExpectFamilies(expected, words.Run(*wide, scorer));
  }
}

TEST_P(WidePhraseTest, pruned_top_matches_full_top) {
  const irs::BM25 scorer;
  const PositionalIndex index{_docs, scorer};
  const auto expect_same = [&](const irs::Filter& filter) {
    const auto full = TopOf(index, filter, scorer, false);
    const auto pruned = TopOf(index, filter, scorer, true);
    ASSERT_EQ(tests::kTop, full.scores.size());
    ASSERT_EQ(full.scores.size(), pruned.scores.size());
    for (size_t i = 0; i != full.scores.size(); ++i) {
      EXPECT_FLOAT_EQ(full.scores[i], pruned.scores[i]) << i;
    }
    EXPECT_LE(pruned.reached, full.reached);
  };
  for (const auto& phrase : kPhrases) {
    if (!GetParam().reads_once && HasGapRange(phrase)) {
      continue;
    }
    SCOPED_TRACE(Describe(phrase));
    expect_same(*PhraseOf<irs::ByPrefixOptions>(phrase));
    expect_same(*Beside(phrase, "x", irs::Occur::Should));
    expect_same(*Beside(phrase, "b0", irs::Occur::Must));
  }
}

TEST_P(WidePhraseTest, threads_share_one_query) {
  const irs::RawTF scorer;
  const PositionalIndex index{_docs, scorer};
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
  const auto docs = Corpus({.docs = 3000, .words = 2000, .reads_once = true});
  const PositionalIndex warm{docs, scorer};
  const PositionalIndex cold{docs, scorer, tests::ScriptedDirectory(this)};
  for (const auto& phrase : kPhrases) {
    SCOPED_TRACE(Describe(phrase));
    const auto filter = PhraseOf<irs::ByPrefixOptions>(phrase);
    const auto expected = warm.Run(*filter, scorer);
    tests::DropScriptedMappings();
    duckdb::PageResidency::Invalidate();
    tests::ExpectFamilies(expected, cold.Run(*filter, scorer));
  }
}

INSTANTIATE_TEST_SUITE_P(
  Shapes, WidePhraseTest,
  ::testing::Values(Shape{.docs = 3000, .words = 2000, .reads_once = true},
                    Shape{.docs = 3000, .words = 40, .reads_once = false}));

}  // namespace
