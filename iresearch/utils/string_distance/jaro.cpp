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

#include <algorithm>
#include <array>
#include <bit>
#include <span>
#include <string_view>
#include <tuple>

#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/simd.hpp"
#include "iresearch/utils/string_distance.hpp"
#include "iresearch/utils/string_distance/lanes.hpp"
#include "iresearch/utils/string_distance/pattern_index.hpp"
#include "iresearch/utils/string_distance/units.hpp"

#pragma clang diagnostic ignored "-Wpsabi"

namespace irs {
namespace string_distance {
namespace {

constexpr size_t kMaxPrefix = 4;
constexpr double kPrefixWeight = 0.1;
constexpr double kBoostThreshold = 0.7;
constexpr double kBoundSlack = 1e-12;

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
                                 Bytes* buffer, LaneMatches& found,
                                 InterruptBudget& budget) {
  using Word = WordOf<kBytes>;
  using V = LaneVec<Word>;
  constexpr size_t kParts = sizeof(Word);
  auto* const matches = reinterpret_cast<LaneWords<Word>*>(buffer);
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
      Compiled<kIsa, Pattern::template Match<Word>>::Run(pattern, unit, 0,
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

template<JaroMetric kMetric>
class JaroPair {
 public:
  explicit JaroPair(const DistanceContext& context)
    : _budget{context},
      _positions{context.allocator, context.allocator, context.allocator},
      _units{context.allocator},
      _matches{context.allocator} {}

  InterruptBudget& Budget() noexcept { return _budget; }

  double Run(TextUnit unit, std::string_view a, std::string_view b,
             double cutoff) {
    const size_t prefix = CountUnits(unit, StripPrefix(unit, a, b));
    return WithUnits(
      unit, a, b, _units,
      [&]<typename Unit>(std::span<const Unit> x, std::span<const Unit> y) {
        return RunUnits(x, y, prefix, cutoff);
      });
  }

 private:
  template<typename Unit>
  double RunUnits(std::span<const Unit> pattern, std::span<const Unit> text,
                  size_t prefix, double cutoff) {
    const size_t pattern_size = prefix + pattern.size();
    const size_t text_size = prefix + text.size();
    const size_t shorter = std::min(pattern_size, text_size);
    if (shorter == 0) {
      return 0;
    }
    size_t same = prefix;
    while (same < std::min(kMaxPrefix, shorter) &&
           pattern[same - prefix] == text[same - prefix]) {
      ++same;
    }
    const auto score = [&](size_t common, size_t transpositions) {
      return Similarity<kMetric>(
        static_cast<double>(pattern_size), static_cast<double>(text_size),
        static_cast<double>(common), static_cast<double>(transpositions),
        static_cast<double>(std::min(same, kMaxPrefix)));
    };
    if (score(shorter, 0) + kBoundSlack < cutoff) {
      return 0;
    }
    const auto [found, crossed] =
      Match(pattern, text,
            MatchBound(static_cast<uint32_t>(pattern_size),
                       static_cast<uint32_t>(text_size)));
    const size_t common = prefix + found;
    if (common == 0) {
      return 0;
    }
    const double similarity = score(common, crossed / 2);
    return similarity < cutoff ? 0 : similarity;
  }

  struct Matches {
    size_t common;
    size_t crossed;
  };

  template<typename Unit>
  Matches Match(std::span<const Unit> pattern, std::span<const Unit> text,
                uint32_t bound) {
    text = text.first(std::min<size_t>(text.size(), pattern.size() + bound));
    pattern =
      pattern.first(std::min<size_t>(pattern.size(), text.size() + bound));
    if (pattern.empty() || text.empty()) {
      return {.common = 0, .crossed = 0};
    }
    auto& positions = std::get<UnitPositions<Unit>>(_positions);
    positions.Build(pattern);
    uint32_t* firsts = positions.First();
    const uint32_t* next = positions.Next();
    auto* matched = _matches.Reserve<Unit>(text.size() + pattern.size() + 2);
    auto* taken = reinterpret_cast<uint8_t*>(matched + text.size() + 1);
    std::fill_n(taken, pattern.size() + 1, 0);
    size_t common = 0;
    for (uint32_t i = 0; i < text.size(); ++i) {
      uint32_t& first = firsts[positions.Slot(text[i])];
      const uint32_t low = std::max(i, bound) - bound;
      uint32_t at = first;
      while (at - 1 < low) {
        at = next[at];
      }
      const bool hit = at - 1 <= i + bound;
      taken[at] = hit;
      first = hit ? next[at] : at;
      matched[common] = text[i];
      common += hit;
    }
    positions.Clear(pattern);
    _budget.Spend((text.size() + pattern.size()) / kWordChunks);
    size_t crossed = 0;
    size_t seen = 0;
    for (size_t i = 0; i < pattern.size(); ++i) {
      crossed += taken[i + 1] & (matched[seen] != pattern[i]);
      seen += taken[i + 1];
    }
    return {.common = common, .crossed = crossed};
  }

  InterruptBudget _budget;
  std::tuple<UnitPositions<uint8_t>, UnitPositions<char16_t>,
             UnitPositions<char32_t>>
    _positions;
  UnitBuffers _units;
  TrackedBuffer _matches;
};

template<JaroMetric kMetric>
class JaroKernel {
 public:
  static constexpr bool kStripsAffixes = false;
  static constexpr bool kHasLimits = false;
  static constexpr bool kFindsEqual = true;
  static constexpr bool kSharesPattern = true;
  static constexpr size_t kMaxUnits = kWordBits;

  JaroKernel(TextUnit unit, const double* cutoffs, double* out,
             const DistanceContext& context)
    : _unit{unit},
      _cutoffs{cutoffs},
      _out{out},
      _pair{context},
      _buffer(kMaxUnits * kWordChunks) {}

  void OneEmpty(uint32_t at, size_t) noexcept { _out[at] = 0; }

  void BothEqual(uint32_t at) noexcept {
    _out[at] = _cutoffs && _cutoffs[at] > 1 ? 0 : 1;
  }

  void Pair(std::string_view a, std::string_view b, uint32_t at) {
    _out[at] = _pair.Run(_unit, a, b, _cutoffs ? _cutoffs[at] : 0);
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
            pattern, group, _buffer.data(), found, _pair.Budget());
        }
      });
      Compiled<kIsa, ScoreLanes<kMetric>>::Run(group, found,
                                               similarities.data());
    });
    for (size_t lane = 0; lane < group.count; ++lane) {
      const uint32_t at = group.at[lane];
      const double similarity = similarities[lane];
      _out[at] = _cutoffs && similarity < _cutoffs[at] ? 0 : similarity;
    }
  }

 private:
  TextUnit _unit;
  const double* _cutoffs;
  double* _out;
  JaroPair<kMetric> _pair;
  ScratchVector<Bytes> _buffer;
};

}  // namespace
}  // namespace string_distance

double JaroSimilarity(JaroMetric metric, TextUnit unit, std::string_view a,
                      std::string_view b) {
  return Resolve(metric, [&]<JaroMetric kMetric> {
    const auto context = string_distance::UncheckedContext();
    return string_distance::JaroPair<kMetric>{context}.Run(unit, a, b, 0);
  });
}

void JaroSimilarities(JaroMetric metric, const DistanceBatch& batch,
                      const double* cutoffs, double* out) {
  Resolve(metric, [&]<JaroMetric kMetric> {
    string_distance::JaroKernel<kMetric> kernel{batch.unit, cutoffs, out,
                                                batch.context};
    string_distance::LaneRun{kernel, batch}.Run();
  });
}

}  // namespace irs
