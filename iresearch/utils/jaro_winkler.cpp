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

#include "iresearch/utils/jaro_winkler.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>

#include <algorithm>
#include <array>
#include <bit>

namespace irs {
namespace {

constexpr double kPrefixWeight = 0.1;
constexpr int64_t kWordBits = 64;
constexpr size_t kAlphabet = 256;

int64_t Words(int64_t size) noexcept {
  return (size + kWordBits - 1) / kWordBits;
}

void SetMasks(std::string_view text, uint64_t* masks) noexcept {
  for (size_t i = 0; i < text.size(); ++i) {
    masks[(i / kWordBits) * kAlphabet + static_cast<uint8_t>(text[i])] |=
      uint64_t{1} << (i % kWordBits);
  }
}

bool LengthFilter(int64_t p_len, int64_t t_len, double score_cutoff) noexcept {
  if (p_len == 0 || t_len == 0) {
    return false;
  }
  const auto min_len = static_cast<double>(std::min(p_len, t_len));
  double sim = min_len / static_cast<double>(p_len) +
               min_len / static_cast<double>(t_len) + 1.0;
  sim /= 3.0;
  return sim >= score_cutoff;
}

bool CommonFilter(int64_t p_len, int64_t t_len, int64_t common,
                  double score_cutoff) noexcept {
  if (common == 0) {
    return false;
  }
  double sim = 0;
  sim += static_cast<double>(common) / static_cast<double>(p_len);
  sim += static_cast<double>(common) / static_cast<double>(t_len);
  sim += 1.0;
  sim /= 3.0;
  return sim >= score_cutoff;
}

double Similarity(int64_t p_len, int64_t t_len, int64_t common,
                  int64_t transpositions) noexcept {
  transpositions /= 2;
  double sim = 0;
  sim += static_cast<double>(common) / static_cast<double>(p_len);
  sim += static_cast<double>(common) / static_cast<double>(t_len);
  sim += (static_cast<double>(common) - static_cast<double>(transpositions)) /
         static_cast<double>(common);
  return sim / 3.0;
}

double Cutoff(double sim, double score_cutoff) noexcept {
  return sim >= score_cutoff ? sim : 0;
}

int64_t TrimToBound(std::string_view& p, std::string_view& t) noexcept {
  const auto p_len = static_cast<int64_t>(p.size());
  const auto t_len = static_cast<int64_t>(t.size());
  if (t_len > p_len) {
    const int64_t bound = t_len / 2 - 1;
    if (t_len > p_len + bound) {
      t = t.substr(0, static_cast<size_t>(p_len + bound));
    }
    return bound;
  }
  const int64_t bound = p_len / 2 - 1;
  if (p_len > t_len + bound) {
    p = p.substr(0, static_cast<size_t>(t_len + bound));
  }
  return bound;
}

struct Matches {
  int64_t common;
  int64_t transpositions;
};

Matches MatchWord(const uint64_t* masks, std::string_view p, std::string_view t,
                  int64_t bound, int64_t p_len, int64_t t_len,
                  double score_cutoff, int64_t prefix,
                  bool& rejected) noexcept {
  uint64_t p_flag = 0;
  uint64_t t_flag = 0;
  uint64_t window =
    bound + 1 >= kWordBits ? ~uint64_t{0} : (uint64_t{1} << (bound + 1)) - 1;
  const auto size = static_cast<int64_t>(t.size());
  for (int64_t j = 0; j < size; ++j) {
    const uint64_t match = masks[static_cast<uint8_t>(t[j])] & window & ~p_flag;
    p_flag |= match & (0 - match);
    t_flag |= static_cast<uint64_t>(match != 0) << j;
    window = j < bound ? (window << 1) | 1 : window << 1;
  }
  const int64_t common = prefix + std::popcount(p_flag);
  if (!CommonFilter(p_len, t_len, common, score_cutoff)) {
    rejected = true;
    return {};
  }
  int64_t transpositions = 0;
  for (; t_flag != 0; t_flag &= t_flag - 1, p_flag &= p_flag - 1) {
    transpositions +=
      p[std::countr_zero(p_flag)] != t[std::countr_zero(t_flag)];
  }
  return {.common = common, .transpositions = transpositions};
}

Matches MatchBlock(const uint64_t* masks, std::string_view p,
                   std::string_view t, int64_t bound, int64_t p_len,
                   int64_t t_len, double score_cutoff, int64_t prefix,
                   bool& rejected) {
  const auto p_size = static_cast<int64_t>(p.size());
  const auto t_size = static_cast<int64_t>(t.size());
  absl::InlinedVector<uint64_t, 8> p_flag(static_cast<size_t>(Words(p_size)));
  absl::InlinedVector<uint64_t, 8> t_flag(static_cast<size_t>(Words(t_size)));
  for (int64_t j = 0; j < t_size; ++j) {
    const int64_t lo = std::max<int64_t>(0, j - bound);
    const int64_t hi = std::min<int64_t>(p_size - 1, j + bound);
    const auto byte = static_cast<uint8_t>(t[j]);
    for (int64_t w = lo / kWordBits; w <= hi / kWordBits; ++w) {
      uint64_t match = masks[w * kAlphabet + byte] & ~p_flag[w];
      if (w == lo / kWordBits) {
        match &= ~uint64_t{0} << (lo % kWordBits);
      }
      if (w == hi / kWordBits) {
        match &= ~uint64_t{0} >> (kWordBits - 1 - hi % kWordBits);
      }
      if (match != 0) {
        p_flag[w] |= match & (0 - match);
        t_flag[j / kWordBits] |= uint64_t{1} << (j % kWordBits);
        break;
      }
    }
  }
  int64_t common = prefix;
  for (const uint64_t flags : p_flag) {
    common += std::popcount(flags);
  }
  if (!CommonFilter(p_len, t_len, common, score_cutoff)) {
    rejected = true;
    return {};
  }
  int64_t transpositions = 0;
  size_t p_word = 0;
  uint64_t p_bits = p_flag[0];
  for (size_t t_word = 0; t_word < t_flag.size(); ++t_word) {
    for (uint64_t t_bits = t_flag[t_word]; t_bits != 0; t_bits &= t_bits - 1) {
      while (p_bits == 0) {
        p_bits = p_flag[++p_word];
      }
      transpositions += p[p_word * kWordBits + std::countr_zero(p_bits)] !=
                        t[t_word * kWordBits + std::countr_zero(t_bits)];
      p_bits &= p_bits - 1;
    }
  }
  return {.common = common, .transpositions = transpositions};
}

double Jaro(std::string_view p, std::string_view t, double score_cutoff,
            const uint64_t* pattern_masks) {
  const auto p_len = static_cast<int64_t>(p.size());
  const auto t_len = static_cast<int64_t>(t.size());
  if (!LengthFilter(p_len, t_len, score_cutoff)) {
    return 0.0;
  }
  if (p_len == 1 && t_len == 1) {
    return static_cast<double>(p[0] == t[0]);
  }
  const int64_t bound = TrimToBound(p, t);
  int64_t prefix = 0;
  if (!pattern_masks) {
    prefix = absl::c_mismatch(p, t).first - p.begin();
    p.remove_prefix(static_cast<size_t>(prefix));
    t.remove_prefix(static_cast<size_t>(prefix));
  }
  Matches matches{.common = prefix, .transpositions = 0};
  if (!p.empty() && !t.empty()) {
    bool rejected = false;
    if (p.size() <= kWordBits && t.size() <= kWordBits) {
      std::array<uint64_t, kAlphabet> local;
      const uint64_t* masks = pattern_masks;
      if (!masks) {
        local.fill(0);
        SetMasks(p, local.data());
        masks = local.data();
      }
      matches = MatchWord(masks, p, t, bound, p_len, t_len, score_cutoff,
                          prefix, rejected);
    } else {
      std::vector<uint64_t> local;
      const uint64_t* masks = pattern_masks;
      if (!masks) {
        local.resize(static_cast<size_t>(Words(p.size())) * kAlphabet);
        SetMasks(p, local.data());
        masks = local.data();
      }
      matches = MatchBlock(masks, p, t, bound, p_len, t_len, score_cutoff,
                           prefix, rejected);
    }
    if (rejected) {
      return 0.0;
    }
  }
  return Cutoff(
    Similarity(p_len, t_len, matches.common, matches.transpositions),
    score_cutoff);
}

double JaroWinkler(std::string_view p, std::string_view t, double score_cutoff,
                   const uint64_t* pattern_masks) {
  const auto max_prefix = std::min<size_t>({p.size(), t.size(), 4});
  size_t prefix = 0;
  while (prefix < max_prefix && t[prefix] == p[prefix]) {
    ++prefix;
  }
  double jaro_cutoff = score_cutoff;
  if (jaro_cutoff > 0.7) {
    const double prefix_sim = static_cast<double>(prefix) * kPrefixWeight;
    jaro_cutoff =
      prefix_sim >= 1.0
        ? 0.7
        : std::max(0.7, (prefix_sim - jaro_cutoff) / (prefix_sim - 1.0));
  }
  double sim = Jaro(p, t, jaro_cutoff, pattern_masks);
  if (sim > 0.7) {
    sim += static_cast<double>(prefix) * kPrefixWeight * (1.0 - sim);
  }
  return Cutoff(sim, score_cutoff);
}

}  // namespace

double JaroSimilarity(std::string_view s1, std::string_view s2,
                      double score_cutoff) {
  return Jaro(s1, s2, score_cutoff, nullptr);
}

double JaroWinklerSimilarity(std::string_view s1, std::string_view s2,
                             double score_cutoff) {
  return JaroWinkler(s1, s2, score_cutoff, nullptr);
}

JaroPattern::JaroPattern(std::string pattern)
  : _pattern{std::move(pattern)},
    _masks(static_cast<size_t>(std::max<int64_t>(
             1, Words(static_cast<int64_t>(_pattern.size())))) *
           kAlphabet) {
  SetMasks(_pattern, _masks.data());
}

double JaroPattern::Jaro(std::string_view text, double score_cutoff) const {
  return irs::Jaro(_pattern, text, score_cutoff, _masks.data());
}

double JaroPattern::JaroWinkler(std::string_view text,
                                double score_cutoff) const {
  return irs::JaroWinkler(_pattern, text, score_cutoff, _masks.data());
}

}  // namespace irs
