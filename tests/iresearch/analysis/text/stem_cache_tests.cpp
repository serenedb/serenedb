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

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <iresearch/analysis/text/dict/stem_cache.hpp>
#include <iresearch/analysis/text/term_view.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/utils/snowball_stemmer.hpp>
#include <iresearch/utils/tracked.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "test_alloc.hpp"

namespace {

using irs::analysis::dict::StemCache;
using irs::analysis::dict::StemUncached;

constexpr size_t kMiB = size_t{1} << 20;

struct StemCacheTest : ::testing::Test {
  irs::stemmer_ptr stemmer{irs::make_stemmer_ptr("en", nullptr)};
  StemCache cache{TestAlloc()};

  std::optional<std::string> Cached(std::string_view word) {
    auto stemmed = cache.Stem(stemmer.get(), irs::MakeTermView(word));
    if (!stemmed) {
      return std::nullopt;
    }
    return std::string{*stemmed};
  }

  std::optional<std::string> Uncached(std::string_view word) {
    auto stemmed = StemUncached(stemmer.get(), word);
    if (!stemmed) {
      return std::nullopt;
    }
    return std::string{*stemmed};
  }
};

TEST_F(StemCacheTest, cached_matches_uncached_across_key_tiers) {
  const std::vector<std::string> words{
    "running",
    "jumps",
    "easily",
    "cats",
    "a",
    "internationalization",
    "characteristically",
    "antidisestablishmentarianism",
    "supercalifragilisticexpialidocious",
    "12345",
    "Résumé",
    "наледь",
  };
  for (const auto& word : words) {
    EXPECT_EQ(Uncached(word), Cached(word)) << word;
    EXPECT_EQ(Uncached(word), Cached(word)) << word;
  }
}

TEST_F(StemCacheTest, repeated_calls_are_stable) {
  const auto first = Cached("running");
  ASSERT_TRUE(first);
  EXPECT_EQ("run", *first);
  for (int i = 0; i < 100; ++i) {
    EXPECT_EQ(first, Cached("running"));
  }
}

TEST_F(StemCacheTest, tier_boundaries_round_trip) {
  for (const size_t len : {size_t{11}, size_t{12}, size_t{13}, size_t{22},
                           size_t{23}, size_t{40}}) {
    std::string word(len, 'q');
    word.front() = 'r';
    EXPECT_EQ(Uncached(word), Cached(word)) << "len=" << len;
    EXPECT_EQ(Uncached(word), Cached(word)) << "len=" << len;
  }
}

TEST_F(StemCacheTest, memory_grows_and_respects_caps) {
  EXPECT_EQ(0u, cache.MemoryBytes());
  ASSERT_TRUE(Cached("running"));
  EXPECT_GT(cache.MemoryBytes(), 0u);

  for (size_t i = 0; i < 300'000; ++i) {
    const std::string word = "w" + std::to_string(i);
    const std::string long_word = "wordingwording" + std::to_string(i);
    cache.Stem(stemmer.get(), irs::MakeTermView(std::string_view{word}));
    cache.Stem(stemmer.get(), irs::MakeTermView(std::string_view{long_word}));
  }
  EXPECT_LE(cache.MemoryBytes(), size_t{8} << 20);
  EXPECT_EQ(Uncached("running"), Cached("running"));
  EXPECT_EQ(Uncached("jumps"), Cached("jumps"));
}

TEST(StemCacheBudgetTest, charges_its_account) {
  irs::SharedBudget session{irs::gRootBudget,
                            irs::SharedBudget::kUnlimited - 1};
  {
    irs::LocalBudget budget{session};
    StemCache cache{irs::TrackedAllocator<>{budget}};
    EXPECT_EQ(0, session.Used());
    const std::string stem(64, 's');
    cache.Insert(irs::MakeTermView("word"), stem);
    EXPECT_LT(0u, cache.MemoryBytes());
    EXPECT_LE(cache.MemoryBytes(), session.Used());
  }
  EXPECT_EQ(0, session.Used());
}

TEST(StemCacheBudgetTest, refused_insert_leaves_no_entry) {
  irs::SharedBudget session{irs::gRootBudget, kMiB};
  {
    irs::LocalBudget budget{session};
    StemCache cache{irs::TrackedAllocator<>{budget}};
    const auto word = irs::MakeTermView("word");
    EXPECT_THROW(cache.Insert(word, std::string(2 * kMiB, 's')),
                 duckdb::OutOfMemoryException);
    EXPECT_EQ(nullptr, cache.Find(word));
    const std::string stem(64, 's');
    EXPECT_EQ(stem, cache.Insert(word, stem).AsView());
    ASSERT_NE(nullptr, cache.Find(word));
    EXPECT_EQ(stem, cache.Find(word)->AsView());
  }
  EXPECT_EQ(0, session.Used());
}

TEST(StemCacheBudgetTest, long_word_keys_charge_its_account) {
  irs::SharedBudget session{irs::gRootBudget, kMiB};
  {
    irs::LocalBudget budget{session};
    StemCache cache{irs::TrackedAllocator<>{budget}};
    const std::string huge(2 * kMiB, 'w');
    const auto huge_word = irs::MakeTermView(huge);
    EXPECT_THROW(cache.Insert(huge_word, "s"), duckdb::OutOfMemoryException);
    EXPECT_EQ(nullptr, cache.Find(huge_word));
    const std::string word(40, 'w');
    const auto long_word = irs::MakeTermView(word);
    EXPECT_EQ("s", cache.Insert(long_word, "s").AsView());
    ASSERT_NE(nullptr, cache.Find(long_word));
    EXPECT_EQ("s", cache.Find(long_word)->AsView());
  }
  EXPECT_EQ(0, session.Used());
}

TEST(StemCacheBudgetTest, evicted_long_word_keys_are_freed) {
  constexpr size_t kEntries = size_t{1} << 16;
  const auto word = [](size_t i) {
    return absl::StrCat(std::string(32, 'w'), i);
  };
  irs::SharedBudget session{irs::gRootBudget,
                            irs::SharedBudget::kUnlimited - 1};
  {
    irs::LocalBudget budget{session};
    StemCache cache{irs::TrackedAllocator<>{budget}};
    for (size_t i = 0; i < 2 * kEntries; ++i) {
      cache.Insert(irs::MakeTermView(word(i)), "s");
    }
    const auto last = word(2 * kEntries - 1);
    ASSERT_NE(nullptr, cache.Find(irs::MakeTermView(last)));
    EXPECT_EQ("s", cache.Find(irs::MakeTermView(last))->AsView());
  }
  EXPECT_EQ(0, session.Used());
}

TEST(StemCacheBudgetTest, failed_compaction_empties_the_cache) {
  constexpr size_t kEntries = size_t{1} << 16;
  const std::string stem(32, 's');
  const auto word = [](size_t i) { return absl::StrCat("w", i); };
  irs::SharedBudget session{irs::gRootBudget,
                            irs::SharedBudget::kUnlimited - 1};
  {
    irs::LocalBudget budget{session};
    StemCache cache{irs::TrackedAllocator<>{budget}};
    for (size_t i = 0; i < kEntries; ++i) {
      cache.Insert(irs::MakeTermView(word(i)), stem);
    }

    session.SetLimit(session.Used());
    const auto charge = [&](size_t bytes) {
      try {
        budget.Charge(bytes);
        return true;
      } catch (const duckdb::OutOfMemoryException&) {
        return false;
      }
    };
    size_t held = 0;
    for (size_t step = kMiB; step != 0; step /= 2) {
      while (charge(step)) {
        held += step;
      }
    }
    session.SetLimit(session.Used() + 64 * 1024);

    EXPECT_THROW(cache.Insert(irs::MakeTermView("overflow"), stem),
                 duckdb::OutOfMemoryException);
    size_t found = 0;
    for (size_t i = 0; i < kEntries; ++i) {
      found += cache.Find(irs::MakeTermView(word(i))) ? 1 : 0;
    }
    EXPECT_EQ(0u, found);
    EXPECT_EQ(nullptr, cache.Find(irs::MakeTermView("overflow")));

    budget.Free(held);
    session.SetLimit(irs::SharedBudget::kUnlimited - 1);
    EXPECT_EQ(stem, cache.Insert(irs::MakeTermView(word(0)), stem).AsView());
  }
  EXPECT_EQ(0, session.Used());
}

TEST_F(StemCacheTest, compaction_keeps_survivors_of_every_key_tier) {
  constexpr size_t kEntries = size_t{1} << 16;
  const auto word = [](size_t i) {
    switch (i % 3) {
      case 0:
        return absl::StrCat("w", i);
      case 1:
        return absl::StrCat("medium-", i, "-word");
      default:
        return absl::StrCat("a-rather-long-word-", i, "-past-24-bytes");
    }
  };
  const auto stem = [](size_t i) {
    return i % 2 == 0 ? absl::StrCat("s", i) : absl::StrCat("a-long-stem-", i);
  };
  for (size_t i = 0; i <= kEntries; ++i) {
    cache.Insert(irs::MakeTermView(word(i)), stem(i));
  }
  size_t found[3] = {};
  for (size_t i = 0; i <= kEntries; ++i) {
    const auto key = word(i);
    if (const auto* stored = cache.Find(irs::MakeTermView(key))) {
      EXPECT_EQ(stem(i), stored->AsView()) << key;
      ++found[i % 3];
    }
  }
  EXPECT_EQ(kEntries / 2 + 1, found[0] + found[1] + found[2]);
  EXPECT_LT(0u, found[1]);
  EXPECT_LT(0u, found[2]);
}

}  // namespace
