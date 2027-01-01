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

#include <algorithm>
#include <array>
#include <bit>
#include <limits>
#include <span>
#include <string_view>
#include <type_traits>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/distance/string/lanes.hpp"
#include "iresearch/utils/distance/string/pattern_index.hpp"
#include "iresearch/utils/distance/string/scratch.hpp"
#include "iresearch/utils/distance/string/units.hpp"
#include "iresearch/utils/distance/string_distance.hpp"
#include "iresearch/utils/meta/dispatch.hpp"

#pragma clang diagnostic ignored "-Wpsabi"

namespace irs {
namespace string_distance {
namespace {

constexpr size_t kMaxPrefix = 4;
constexpr double kPrefixWeight = 0.1;
constexpr double kBoostThreshold = 0.7;
constexpr double kBoundSlack = 1e-12;
constexpr size_t kInlineTextBytes = 256;

template<JaroMetric kMetric>
IRS_FORCE_INLINE double Similarity(double a_size, double b_size, double common,
                                   double transpositions,
                                   double prefix) noexcept {
  double similarity = common / a_size;
  similarity += common / b_size;
  similarity += (common - transpositions) / common;
  similarity /= 3.0;
  if constexpr (kMetric == JaroMetric::JaroWinkler) {
    const double boosted =
      similarity + prefix * kPrefixWeight * (1.0 - similarity);
    return similarity > kBoostThreshold ? boosted : similarity;
  } else {
    return similarity;
  }
}

IRS_FORCE_INLINE inline uint32_t MatchBound(uint32_t a, uint32_t b) noexcept {
  return std::max(std::max(a, b) / 2, 1U) - 1;
}

template<typename V>
IRS_FORCE_INLINE V LowestBit(const V& bits) noexcept {
  return bits & (V{} - bits);
}

template<typename V>
IRS_FORCE_INLINE V IsZero(const V& bits) noexcept {
  return std::bit_cast<V>(bits == V{});
}

struct LaneMatches {
  std::array<uint8_t, kLanes> common;
  std::array<uint8_t, kLanes> crossed;
  std::array<uint8_t, kLanes> prefix;
};

template<Isa kIsa, size_t kBytes, typename Pattern>
IRS_FORCE_INLINE void MatchLanes(const Pattern& pattern, LaneGroup& group,
                                 LaneMatches& found, InterruptBudget& budget) {
  using Word = WordOf<kBytes>;
  using V = LaneVec<Word>;
  constexpr size_t kParts = sizeof(Word);
  std::array<LaneWords<Word>, kWordBits> matches;
  std::array<uint8_t, kLanes> bounds;
  for (size_t lane = 0; lane < kLanes; ++lane) {
    bounds[lane] = static_cast<uint8_t>(
      MatchBound(group.pattern_size[lane], group.text_size[lane]));
  }
  const std::array<Bytes, kParts> bound_bytes{simd::Load<Bytes>(bounds.data())};
  const auto bound = Widen<Word>(bound_bytes.data());
  const auto rows =
    LowRows<Word>(Remaining(group.pattern_size, 0, uint32_t{kWordBits}));
  auto window = LowRows<Word>(bound_bytes[0] + uint8_t{1});
  LaneWords<Word> taken{};
  LaneWords<Word> same = rows;
  LaneWords<Word> prefix{};
  size_t at = 0;
  ForEachUnit<kIsa>(
    group, 1, budget,
    [&]<bool kAll>(const Bytes* unit, const Bytes& active) IRS_FORCE_INLINE {
      auto& match = matches[at];
      Compiled<kIsa, Pattern::template Match<kIsa, Word>>::Run(pattern, unit, 0,
                                                               match);
      std::array<Bytes, kParts> bytes;
      bytes.fill(kAll ? ~Bytes{} : active);
      const auto running = Widen<Word>(bytes.data());
      for (size_t part = 0; part < kParts; ++part) {
        const V equal = match[part] & rows[part] & running[part];
        if (at < kMaxPrefix) {
          same[part] &= equal >> static_cast<Word>(at);
          prefix[part] += same[part] & static_cast<Word>(1);
        }
        const V free = AndNot(taken[part], equal & window[part]);
        taken[part] |= LowestBit(free);
        match[part] = AndNot(IsZero(free), equal);
        const auto grows = bound[part] > V{} + static_cast<Word>(at);
        window[part] = (window[part] << 1) |
                       (std::bit_cast<V>(grows) & static_cast<Word>(1));
      }
      ++at;
    });
  LaneWords<Word> common;
  for (size_t part = 0; part < kParts; ++part) {
    common[part] = __builtin_elementwise_popcount(taken[part]);
  }
  LaneWords<Word> crossed{};
  for (size_t i = 0; i < group.longest_text; ++i) {
    for (size_t part = 0; part < kParts; ++part) {
      const V match = matches[i][part];
      const V next = AndNot(IsZero(match), LowestBit(taken[part]));
      crossed[part] +=
        AndNot(IsZero(next), IsZero(match & next)) & static_cast<Word>(1);
      taken[part] ^= next;
    }
  }
  simd::Store(found.common.data(), Narrow<Word>(common));
  simd::Store(found.crossed.data(), Narrow<Word>(crossed));
  simd::Store(found.prefix.data(), Narrow<Word>(prefix));
}

template<JaroMetric kMetric>
IRS_FORCE_INLINE void ScoreLanes(const LaneGroup& group,
                                 const LaneMatches& found, double* out) {
  for (size_t lane = 0; lane < kLanes; ++lane) {
    const double similarity = Similarity<kMetric>(
      static_cast<int32_t>(group.pattern_size[lane]),
      static_cast<int32_t>(group.text_size[lane]), found.common[lane],
      found.crossed[lane] / 2, found.prefix[lane]);
    out[lane] = found.common[lane] == 0 ? 0.0 : similarity;
  }
}

struct Matches {
  size_t common;
  size_t crossed;
};

template<typename Unit>
Matches MatchWord(std::span<const Unit> pattern, std::span<const Unit> text,
                  size_t bound) noexcept {
  std::array<Unit, kWordBits> padded{};
  absl::c_copy(pattern, padded.begin());
  const uint64_t rows = ~uint64_t{0} >> (kWordBits - pattern.size());
  std::array<Unit, kWordBits + 1> matched;
  uint64_t taken = 0;
  size_t common = 0;
  Resolve<UnitLanesAxis>(pattern.size(), [&]<size_t kUnits> {
    using Lane = WordOf<sizeof(Unit)>;
    const auto units = simd::Load<simd::Vec<Lane, kUnits>>(padded.data());
    for (size_t i = 0; i < text.size(); ++i) {
      const size_t low = std::max(i, bound) - bound;
      const size_t high = std::min(i + bound, kWordBits - 1);
      const uint64_t window =
        (rows << low) & (~uint64_t{0} >> (kWordBits - 1 - high));
      const uint64_t free =
        uint64_t{simd::MoveMask(units == static_cast<Lane>(text[i]))} & rows &
        window & ~taken;
      taken |= LowestBit(free);
      matched[common] = text[i];
      common += free != 0;
    }
  });
  size_t crossed = 0;
  for (size_t seen = 0; taken != 0; taken = PopBit(taken), ++seen) {
    crossed +=
      pattern[static_cast<size_t>(std::countr_zero(taken))] != matched[seen];
  }
  return {.common = common, .crossed = crossed};
}

template<typename Unit, typename Index>
constexpr size_t LongMatchWords(size_t pattern, size_t text) noexcept {
  return WordsFor<Index>(UnitTable<Unit, Index>::Values(pattern)) +
         WordsFor<Index>(pattern + 1) + WordsFor<Unit>(text + 1) +
         WordsFor<uint8_t>(pattern + 1);
}

template<typename Unit, typename Index>
Matches MatchLong(std::span<const Unit> pattern, std::span<const Unit> text,
                  size_t bound, uint64_t* memory) noexcept {
  UnitTable<Unit, Index> firsts{reinterpret_cast<Index*>(memory)};
  memory += WordsFor<Index>(UnitTable<Unit, Index>::Values(pattern.size()));
  auto* const next = reinterpret_cast<Index*>(memory);
  memory += WordsFor<Index>(pattern.size() + 1);
  auto* const matched = reinterpret_cast<Unit*>(memory);
  memory += WordsFor<Unit>(text.size() + 1);
  auto* const taken = reinterpret_cast<uint8_t*>(memory);
  next[0] = 0;
  for (size_t at = pattern.size(); at != 0; --at) {
    Index& first = firsts[pattern[at - 1]];
    next[at] = first;
    first = static_cast<Index>(at);
  }
  std::fill_n(taken, pattern.size() + 1, 0);
  size_t common = 0;
  for (size_t i = 0; i < text.size(); ++i) {
    Index& first = firsts.Find(text[i]);
    const size_t low = std::max(i, bound) - bound;
    size_t at = first;
    while (at - 1 < low) {
      at = next[at];
    }
    const bool hit = at - 1 <= i + bound;
    taken[at] = hit;
    const size_t following = next[at];
    first = static_cast<Index>(__builtin_unpredictable(hit) ? following : at);
    matched[common] = text[i];
    common += hit;
  }
  size_t crossed = 0;
  size_t seen = 0;
  for (size_t i = 0; i < pattern.size(); ++i) {
    crossed += taken[i + 1] & (matched[seen] != pattern[i]);
    seen += taken[i + 1];
  }
  return {.common = common, .crossed = crossed};
}

template<JaroMetric kMetric>
class JaroPair {
 public:
  explicit JaroPair(duckdb::ClientContext* context) noexcept
    : _budget{context}, _units{context, _inline}, _index{context, {}} {}

  InterruptBudget& Budget() noexcept { return _budget; }

  double Run(TextUnit unit, std::string_view a, std::string_view b,
             double cutoff) {
    const size_t prefix = CountUnits(unit, StripPrefix(unit, a, b));
    return WithUnits(
      unit, a, b, _units,
      [](size_t x, size_t y) {
        return LongMatchWords<char16_t, uint32_t>(std::min(x, y),
                                                  std::max(x, y));
      },
      [&]<typename Unit>(std::span<const Unit> x, std::span<const Unit> y,
                         std::span<uint64_t> spare) {
        return x.size() <= y.size() ? RunUnits(x, y, prefix, cutoff, spare)
                                    : RunUnits(y, x, prefix, cutoff, spare);
      });
  }

 private:
  static constexpr size_t kInlineMatchWords =
    WordsFor<char16_t>(2 * (kInlineTextBytes + kDecodeMargin)) +
    LongMatchWords<char16_t, uint16_t>(kInlineTextBytes, kInlineTextBytes);

  template<typename Unit>
  double RunUnits(std::span<const Unit> pattern, std::span<const Unit> text,
                  size_t prefix, double cutoff, std::span<uint64_t> spare) {
    const size_t pattern_size = prefix + pattern.size();
    const size_t text_size = prefix + text.size();
    if (pattern_size == 0) {
      return 0;
    }
    size_t same = prefix;
    while (same < std::min(kMaxPrefix, pattern_size) &&
           pattern[same - prefix] == text[same - prefix]) {
      ++same;
    }
    const auto score = [&](size_t common, size_t transpositions) {
      return Similarity<kMetric>(
        static_cast<double>(pattern_size), static_cast<double>(text_size),
        static_cast<double>(common), static_cast<double>(transpositions),
        static_cast<double>(std::min(same, kMaxPrefix)));
    };
    if (score(pattern_size, 0) + kBoundSlack < cutoff) {
      return 0;
    }
    const auto [found, crossed] =
      Match(pattern, text, std::max(text_size / 2, size_t{1}) - 1, spare);
    const size_t common = prefix + found;
    if (common == 0) {
      return 0;
    }
    const double similarity = score(common, crossed / 2);
    return !(similarity >= cutoff) ? 0 : similarity;
  }

  template<typename Unit>
  Matches Match(std::span<const Unit> pattern, std::span<const Unit> text,
                size_t bound, std::span<uint64_t> spare) {
    text = text.first(std::min(text.size(), pattern.size() + bound));
    if (pattern.empty()) {
      return {.common = 0, .crossed = 0};
    }
    _budget.Spend((text.size() + pattern.size()) / kWordChunks);
    if (pattern.size() <= kWordBits) {
      return MatchWord(pattern, text, bound);
    }
    return Resolve(
      pattern.size() < std::numeric_limits<uint16_t>::max(), [&]<bool kShort> {
        using Index = std::conditional_t<kShort, uint16_t, uint32_t>;
        const size_t words =
          LongMatchWords<Unit, Index>(pattern.size(), text.size());
        return MatchLong<Unit, Index>(
          pattern, text, bound,
          (words <= spare.size() ? spare : _index.Reserve(words)).data());
      });
  }

  InterruptBudget _budget;
  std::array<uint64_t, std::max(kInlineWords, kInlineMatchWords)> _inline;
  Scratch _units;
  Scratch _index;
};

template<JaroMetric kMetric, Output kOutput>
class JaroKernel {
 public:
  static constexpr bool kStripsAffixes = false;
  static constexpr bool kHasLimits = false;
  static constexpr bool kFindsEqual = true;
  static constexpr bool kSharesPattern = true;
  static constexpr size_t kMaxUnits = kWordBits;

  JaroKernel(const DistanceBatch& batch, const double* cutoffs, double* out,
             const DistanceCheck<double>& check)
    : _unit{batch.unit},
      _cutoffs{cutoffs},
      _out{out},
      _check{check},
      _pair{batch.context} {}

  void OneEmpty(uint32_t at, size_t) noexcept { Store(at, 0); }

  void BothEqual(uint32_t at) noexcept { Store(at, 1); }

  void Pair(std::string_view a, std::string_view b, uint32_t at) {
    Store(at, _pair.Run(_unit, a, b, CutoffAt(at)));
  }

  template<typename Pattern>
  void Group(const Pattern& pattern, LaneGroup& group) {
    LaneMatches found;
    std::array<double, kLanes> similarities;
    Resolve<IsaAxis>(HasAvx512(), [&]<Isa kIsa> {
      Resolve<LaneShapeAxis>(group.longest_pattern, [&]<size_t kBytes> {
        if constexpr (kBytes == kManyWords) {
          SDB_UNREACHABLE();
        } else {
          Compiled<kIsa, MatchLanes<kIsa, kBytes, Pattern>>::Run(
            pattern, group, found, _pair.Budget());
        }
      });
      Compiled<kIsa, ScoreLanes<kMetric>>::Run(group, found,
                                               similarities.data());
    });
    for (size_t lane = 0; lane < group.count; ++lane) {
      Store(group.at[lane], similarities[lane]);
    }
  }

 private:
  double CutoffAt(uint32_t at) const noexcept {
    if constexpr (kOutput == Output::Answers) {
      return _check.bounds[at];
    } else {
      return kOutput == Output::Limited ? _cutoffs[at] : 0;
    }
  }

  IRS_FORCE_INLINE void Store(uint32_t at, double similarity) noexcept {
    const double cutoff = CutoffAt(at);
    if constexpr (kOutput == Output::Answers) {
      _check.answers[at] = (_check.kind == CheckKind::Equal
                              ? similarity == cutoff
                              : similarity >= cutoff) != _check.negated;
    } else {
      _out[at] =
        kOutput == Output::Exact || similarity >= cutoff ? similarity : 0;
    }
  }

  const TextUnit _unit;
  const double* const _cutoffs;
  double* const _out;
  const DistanceCheck<double> _check;
  JaroPair<kMetric> _pair;
};

}  // namespace
}  // namespace string_distance

double JaroSimilarity(JaroMetric metric, TextUnit unit, std::string_view a,
                      std::string_view b, double cutoff) {
  return Resolve(metric, [&]<JaroMetric kMetric> {
    return string_distance::JaroPair<kMetric>{nullptr}.Run(unit, a, b, cutoff);
  });
}

void JaroSimilarities(JaroMetric metric, const DistanceBatch& batch,
                      const double* cutoffs, double* out) {
  using string_distance::Output;
  Resolve(metric, [&]<JaroMetric kMetric> {
    Resolve(cutoffs, [&]<bool kLimited> {
      string_distance::JaroKernel<kMetric,
                                  kLimited ? Output::Limited : Output::Exact>
        kernel{batch, cutoffs, out, {}};
      string_distance::RunLanes(kernel, batch);
    });
  });
}

void CheckJaroSimilarities(JaroMetric metric, const DistanceBatch& batch,
                           const DistanceCheck<double>& check) {
  Resolve(metric, [&]<JaroMetric kMetric> {
    string_distance::JaroKernel<kMetric, string_distance::Output::Answers>
      kernel{batch, nullptr, nullptr, check};
    string_distance::RunLanes(kernel, batch);
  });
}

}  // namespace irs
