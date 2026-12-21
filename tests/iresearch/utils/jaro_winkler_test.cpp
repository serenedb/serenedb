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

#include <iresearch/utils/jaro_winkler.hpp>
#include <iresearch/utils/utf8_utils.hpp>
#include <random>
#include <string>
#include <string_view>
#include <vector>

#include "tests_shared.hpp"

namespace {

std::u32string Decode(std::string_view text) {
  std::u32string out;
  const auto* data = reinterpret_cast<const irs::byte_type*>(text.data());
  for (size_t position = 0; position < text.size();) {
    out.push_back(
      irs::utf8_utils::DecodeReplacing(data, text.size(), position));
  }
  return out;
}

double ReferenceJaro(std::u32string_view p, std::u32string_view t) {
  if (p.empty() || t.empty()) {
    return 0;
  }
  if (p.size() == 1 && t.size() == 1) {
    return p[0] == t[0] ? 1 : 0;
  }
  const auto bound = static_cast<int64_t>(std::max(p.size(), t.size())) / 2 - 1;
  std::vector<bool> p_matched(p.size());
  std::vector<bool> t_matched(t.size());
  int64_t common = 0;
  for (int64_t j = 0; j < static_cast<int64_t>(t.size()); ++j) {
    const int64_t lo = std::max<int64_t>(0, j - bound);
    const int64_t hi =
      std::min<int64_t>(static_cast<int64_t>(p.size()) - 1, j + bound);
    for (int64_t i = lo; i <= hi; ++i) {
      if (!p_matched[i] && p[i] == t[j]) {
        p_matched[i] = true;
        t_matched[j] = true;
        ++common;
        break;
      }
    }
  }
  if (common == 0) {
    return 0;
  }
  int64_t transpositions = 0;
  size_t i = 0;
  for (size_t j = 0; j < t.size(); ++j) {
    if (!t_matched[j]) {
      continue;
    }
    while (!p_matched[i]) {
      ++i;
    }
    transpositions += p[i++] != t[j];
  }
  transpositions /= 2;
  double sim = 0;
  sim += static_cast<double>(common) / static_cast<double>(p.size());
  sim += static_cast<double>(common) / static_cast<double>(t.size());
  sim += (static_cast<double>(common) - static_cast<double>(transpositions)) /
         static_cast<double>(common);
  return sim / 3.0;
}

double ReferenceJaroWinkler(std::u32string_view p, std::u32string_view t) {
  size_t prefix = 0;
  while (prefix < std::min<size_t>({p.size(), t.size(), 4}) &&
         p[prefix] == t[prefix]) {
    ++prefix;
  }
  double sim = ReferenceJaro(p, t);
  if (sim > 0.7) {
    sim += static_cast<double>(prefix) * 0.1 * (1.0 - sim);
  }
  return sim;
}

double Cut(double sim, double cutoff) { return sim >= cutoff ? sim : 0; }

TEST(jaro_winkler_test, matches_a_reference_over_characters) {
  const std::vector<std::string> pieces = {"a",
                                           "b",
                                           "c",
                                           "x",
                                           "\xC3\xA9",
                                           "\xC3\xBC",
                                           "\xD0\x94",
                                           "\xE4\xB8\xAD",
                                           "\xE6\x96\x87",
                                           "\xF0\x9F\x98\x80",
                                           "\xFF",
                                           "\xE4\xB8",
                                           " "};
  std::mt19937_64 rng{42};
  size_t failures = 0;
  for (size_t round = 0; round < 4000 && failures <= 20; ++round) {
    std::string p;
    const size_t p_pieces = rng() % (round % 4 == 0 ? 300 : 70);
    for (size_t k = 0; k < p_pieces; ++k) {
      p += pieces[rng() % pieces.size()];
    }
    std::string t;
    for (size_t k = 0; k < p.size(); ++k) {
      if (rng() % 8 == 0) {
        t += pieces[rng() % pieces.size()];
      } else if (rng() % 16 != 0) {
        t += p[k];
      }
    }
    const auto p32 = Decode(p);
    const auto t32 = Decode(t);
    const double jaro = ReferenceJaro(p32, t32);
    const double winkler = ReferenceJaroWinkler(p32, t32);
    const double cutoff = static_cast<double>(rng() % 5) * 0.25;
    const irs::JaroPattern pattern{p};
    if (irs::JaroSimilarity(p, t) != jaro ||
        irs::JaroWinklerSimilarity(p, t) != winkler ||
        pattern.Jaro(t, 0) != jaro || pattern.JaroWinkler(t, 0) != winkler ||
        irs::JaroSimilarity(p, t, cutoff) != Cut(jaro, cutoff) ||
        irs::JaroWinklerSimilarity(p, t, cutoff) != Cut(winkler, cutoff) ||
        pattern.JaroWinkler(t, cutoff) != Cut(winkler, cutoff)) {
      ++failures;
      ADD_FAILURE() << "round " << round;
    }
  }
  EXPECT_EQ(0u, failures);
}

TEST(jaro_winkler_test, a_cutoff_equal_to_the_similarity_keeps_it) {
  EXPECT_EQ(0.8, irs::JaroWinklerSimilarity("john", "jonathan", 0.8));
  EXPECT_EQ(0.8, irs::JaroPattern{"john"}.JaroWinkler("jonathan", 0.8));
}

}  // namespace
