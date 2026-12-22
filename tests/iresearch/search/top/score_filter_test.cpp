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

#include "iresearch/search/top/score_filter.hpp"
#include <random>
#include <vector>

#include "tests/iresearch/tests_shared.hpp"

namespace {

using irs::doc_id_t;
using irs::score_t;

struct Rows {
  std::vector<doc_id_t> docs;
  std::vector<uint32_t> freqs;
  std::vector<score_t> scores;
  std::vector<score_t> errors;

  void Push(const Rows& from, uint32_t i, score_t spread = 0.f) {
    docs.push_back(from.docs[i]);
    freqs.push_back(from.freqs[i]);
    scores.push_back(from.scores[i]);
    errors.push_back(spread);
  }
};

Rows MakeRows(std::mt19937& rng, uint32_t len) {
  std::uniform_real_distribution<score_t> score{0.f, 10.f};
  std::uniform_int_distribution<uint32_t> freq{1, 8};
  Rows rows;
  doc_id_t doc = irs::doc_limits::kMin;
  for (uint32_t i = 0; i != len; ++i) {
    doc += 1 + rng() % 5;
    rows.docs.push_back(doc);
    rows.freqs.push_back(freq(rng));
    rows.scores.push_back(score(rng));
    rows.errors.push_back(score(rng) / 10.f);
  }
  return rows;
}

template<typename T>
std::vector<T> Head(const std::vector<T>& values, uint32_t n) {
  return {values.begin(), values.begin() + n};
}

}  // namespace

TEST(score_filter_test, scores_keep_the_rows_above_the_bound_in_order) {
  std::mt19937 rng{7};
  for (uint32_t len = 0; len != 100; ++len) {
    const auto rows = MakeRows(rng, len);
    for (const score_t bound : {-1.f, 2.5f, 9.5f, 11.f}) {
      Rows want;
      for (uint32_t i = 0; i != len; ++i) {
        if (rows.scores[i] > bound) {
          want.Push(rows, i);
        }
      }
      const auto n = static_cast<uint32_t>(want.docs.size());
      for (const bool portable : {false, true}) {
        auto got = rows;
        ASSERT_EQ(n, portable ? irs::detail::FilterScoresPortable<true>(
                                  got.docs.data(), got.freqs.data(),
                                  got.scores.data(), len, bound)
                              : irs::detail::FilterScores(
                                  got.docs.data(), got.freqs.data(),
                                  got.scores.data(), len, bound))
          << len << ' ' << bound;
        EXPECT_EQ(want.docs, Head(got.docs, n)) << len << ' ' << bound;
        EXPECT_EQ(want.freqs, Head(got.freqs, n)) << len << ' ' << bound;
        EXPECT_EQ(want.scores, Head(got.scores, n)) << len << ' ' << bound;
        got = rows;
        ASSERT_EQ(
          n, portable
               ? irs::detail::FilterScoresPortable<false>(
                   got.docs.data(), nullptr, got.scores.data(), len, bound)
               : irs::detail::FilterScores(got.docs.data(), got.scores.data(),
                                           len, bound))
          << len << ' ' << bound;
        EXPECT_EQ(want.docs, Head(got.docs, n)) << len << ' ' << bound;
        EXPECT_EQ(want.scores, Head(got.scores, n)) << len << ' ' << bound;
      }
    }
  }
}

TEST(score_filter_test, freqs_keep_the_rows_with_enough_occurrences) {
  std::mt19937 rng{11};
  for (uint32_t len = 0; len != 100; ++len) {
    const auto rows = MakeRows(rng, len);
    for (const uint32_t least : {0U, 1U, 4U, 9U}) {
      Rows want;
      for (uint32_t i = 0; i != len; ++i) {
        if (rows.freqs[i] >= least) {
          want.Push(rows, i);
        }
      }
      const auto n = static_cast<uint32_t>(want.docs.size());
      for (const bool portable : {false, true}) {
        std::vector<doc_id_t> docs(len);
        std::vector<uint32_t> freqs(len);
        ASSERT_EQ(n, (portable ? irs::detail::FilterFreqsPortable
                               : irs::detail::FilterFreqs)(
                       rows.docs.data(), rows.freqs.data(), len, least,
                       docs.data(), freqs.data()))
          << len << ' ' << least;
        EXPECT_EQ(want.docs, Head(docs, n)) << len << ' ' << least;
        EXPECT_EQ(want.freqs, Head(freqs, n)) << len << ' ' << least;
      }
    }
  }
}

TEST(score_filter_test, spread_keeps_the_rows_that_can_reach_the_floor) {
  std::mt19937 rng{13};
  constexpr score_t kWidth = 2.f;
  const auto check = [&]<bool Errors>(const Rows& rows, uint32_t len,
                                      score_t floor) {
    Rows want;
    for (uint32_t i = 0; i != len; ++i) {
      const score_t spread = Errors ? kWidth * rows.errors[i] : 0.f;
      if (!(rows.scores[i] + spread < floor)) {
        want.Push(rows, i, spread);
      }
    }
    const auto n = static_cast<uint32_t>(want.docs.size());
    for (const bool portable : {false, true}) {
      std::vector<doc_id_t> docs(len);
      std::vector<score_t> scores(len);
      std::vector<score_t> spread(len);
      ASSERT_EQ(
        n,
        (portable
           ? irs::detail::FilterSpreadPortable<Errors>
           : irs::detail::FilterSpread<Errors>)(rows.docs.data(),
                                                rows.scores.data(),
                                                rows.errors.data(), kWidth,
                                                floor, len, docs.data(),
                                                scores.data(), spread.data()))
        << len << ' ' << floor;
      EXPECT_EQ(want.docs, Head(docs, n)) << len << ' ' << floor;
      EXPECT_EQ(want.scores, Head(scores, n)) << len << ' ' << floor;
      EXPECT_EQ(want.errors, Head(spread, n)) << len << ' ' << floor;
    }
  };
  for (uint32_t len = 0; len != 100; ++len) {
    const auto rows = MakeRows(rng, len);
    for (const score_t floor : {-1.f, 5.f, 11.f, 13.f}) {
      check.operator()<false>(rows, len, floor);
      check.operator()<true>(rows, len, floor);
    }
  }
}
