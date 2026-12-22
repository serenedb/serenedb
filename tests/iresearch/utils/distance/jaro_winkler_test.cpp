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

#include "iresearch/utils/distance/jaro_winkler.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include <random>
#include <string>
#include <string_view>
#include <vector>

#include "tests/iresearch/tests_shared.hpp"

namespace {

bool IsContinuation(char c) {
  return irs::utf8_utils::IsContinuation(static_cast<uint8_t>(c));
}

std::u32string Decode(std::string_view text) {
  std::u32string out;
  for (size_t position = 0; position < text.size();) {
    size_t length = 1;
    while (position + length < text.size() &&
           IsContinuation(text[position + length])) {
      ++length;
    }
    uint32_t cp = static_cast<uint8_t>(text[position]);
    if (cp >= 0x80 && irs::utf8_utils::DecodeWellFormed(text.data() + position,
                                                        length, cp) != length) {
      cp = irs::utf8_utils::kReplacementChar32;
    }
    if (!IsContinuation(text[position])) {
      out.push_back(cp);
    }
    position += length;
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

constexpr std::string_view kPieces[] = {
  "a",
  "b",
  "c",
  "x",
  " ",
  "\xC3\xA9",
  "\xC3\xBC",
  "\xD0\x94",
  "\xE4\xB8\xAD",
  "\xE6\x96\x87",
  "\xF0\x9F\x98\x80",
  "\xFF",
  "\xE4\xB8",
};
constexpr size_t kAsciiPieces = 5;

std::string Draw(std::mt19937_64& rng, size_t count, size_t kinds) {
  std::string out;
  for (size_t k = 0; k < count; ++k) {
    out += kPieces[rng() % kinds];
  }
  return out;
}

std::string Mutate(std::mt19937_64& rng, std::string_view p) {
  std::string t;
  for (const char c : p) {
    if (rng() % 8 == 0) {
      t += kPieces[rng() % std::size(kPieces)];
    } else if (rng() % 16 != 0) {
      t += c;
    }
  }
  return t;
}

bool Agrees(std::string_view p, std::string_view t, double cutoff) {
  const auto p32 = Decode(p);
  const auto t32 = Decode(t);
  const double jaro = ReferenceJaro(p32, t32);
  const double winkler = ReferenceJaroWinkler(p32, t32);
  const irs::JaroPattern pattern{std::string{p}};
  return irs::JaroSimilarity(p, t) == jaro &&
         irs::JaroWinklerSimilarity(p, t) == winkler &&
         pattern.Jaro(t, 0) == jaro && pattern.JaroWinkler(t, 0) == winkler &&
         irs::JaroSimilarity(p, t, cutoff) == Cut(jaro, cutoff) &&
         irs::JaroWinklerSimilarity(p, t, cutoff) == Cut(winkler, cutoff) &&
         pattern.JaroWinkler(t, cutoff) == Cut(winkler, cutoff);
}

size_t Length(size_t round) { return round % 4 == 0 ? 300 : 70; }

TEST(jaro_winkler_test, matches_a_reference_over_characters) {
  std::mt19937_64 rng{42};
  size_t failures = 0;
  for (size_t round = 0; round < 4000 && failures <= 20; ++round) {
    const auto p = Draw(rng, rng() % Length(round), std::size(kPieces));
    const auto t = Mutate(rng, p);
    if (!Agrees(p, t, static_cast<double>(rng() % 5) * 0.25)) {
      ++failures;
      ADD_FAILURE() << "round " << round;
    }
  }
  EXPECT_EQ(0u, failures);
}

TEST(jaro_winkler_test, ascii_against_other_text_matches_the_reference) {
  std::mt19937_64 rng{7};
  size_t failures = 0;
  for (size_t round = 0; round < 4000 && failures <= 20; ++round) {
    const auto ascii = Draw(rng, rng() % Length(round), kAsciiPieces);
    const auto other = Mutate(rng, ascii);
    const double cutoff = static_cast<double>(rng() % 5) * 0.25;
    if (!Agrees(ascii, other, cutoff) || !Agrees(other, ascii, cutoff)) {
      ++failures;
      ADD_FAILURE() << "round " << round;
    }
  }
  EXPECT_EQ(0u, failures);
}

TEST(jaro_winkler_test, one_accent_at_any_length_matches_the_reference) {
  size_t failures = 0;
  for (size_t length = 2; length <= 272 && failures <= 20; ++length) {
    if (length == 65) {
      length = 240;
    }
    for (size_t at = 0; at + 2 <= length; at += 5) {
      std::string text(length, 'a');
      text[at] = '\xC3';
      text[at + 1] = '\xA9';
      const std::string ascii(length / 2 + 1, 'a');
      if (!Agrees(ascii, text, 0) || !Agrees(text, ascii, 0)) {
        ++failures;
        ADD_FAILURE() << "length " << length << " at " << at;
      }
    }
  }
  EXPECT_EQ(0u, failures);
}

TEST(jaro_winkler_test, a_cutoff_equal_to_the_similarity_keeps_it) {
  EXPECT_EQ(0.8, irs::JaroWinklerSimilarity("john", "jonathan", 0.8));
  EXPECT_EQ(0.8, irs::JaroPattern{"john"}.JaroWinkler("jonathan", 0.8));
}

}  // namespace
