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
#include <absl/base/internal/endian.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <iresearch/utils/term_ranking.hpp>
#include <limits>
#include <random>
#include <string>
#include <vector>

#include "tests_shared.hpp"

namespace irs {
namespace {

void ExpectRanked(const std::vector<std::string>& terms) {
  std::vector<RankedTerm> ranked;
  uint64_t min_key = std::numeric_limits<uint64_t>::max();
  uint64_t max_key = 0;
  for (const auto& term : terms) {
    const auto key = HeadAt(ViewCast<byte_type>(std::string_view{term}), 0);
    min_key = std::min(min_key, key);
    max_key = std::max(max_key, key);
    ranked.push_back({key, static_cast<uint32_t>(ranked.size())});
  }
  std::vector<RankedTerm> spare;
  std::vector<uint32_t> counts;
  RankTerms(ranked, spare, counts, min_key, max_key,
            [&](uint32_t id) { return duckdb::string_t{terms[id]}; });
  std::vector<uint32_t> expected(terms.size());
  absl::c_iota(expected, 0U);
  absl::c_stable_sort(expected, [&](uint32_t lhs, uint32_t rhs) {
    return terms[lhs] < terms[rhs];
  });
  ASSERT_EQ(expected.size(), ranked.size());
  for (size_t i = 0; i != expected.size(); ++i) {
    ASSERT_EQ(expected[i], ranked[i].id) << i << " of " << terms.size();
  }
}

constexpr size_t kSizes[]{2, 255, 256, 257, 1000, 65535, 65536, 70000};

TEST(TermRankingTest, Numbers) {
  std::mt19937_64 rng{7};
  for (const auto size : kSizes) {
    for (const uint64_t range : {uint64_t{5}, uint64_t{1} << 40, uint64_t{0}}) {
      std::vector<std::string> terms(size);
      for (auto& term : terms) {
        term.resize(sizeof(uint64_t));
        absl::big_endian::Store64(term.data(),
                                  range == 0 ? rng() : rng() % range);
      }
      ExpectRanked(terms);
      absl::c_sort(terms);
      ExpectRanked(terms);
      absl::c_reverse(terms);
      ExpectRanked(terms);
    }
  }
}

TEST(TermRankingTest, Texts) {
  std::mt19937_64 rng{7};
  for (const auto size : kSizes) {
    for (const std::string_view prefix : {"", "t", "https://example.com/"}) {
      std::vector<std::string> terms(size);
      for (auto& term : terms) {
        term = absl::StrCat(prefix, rng() % 100000, "_", rng() % 1000);
      }
      ExpectRanked(terms);
    }
  }
}

}  // namespace
}  // namespace irs
