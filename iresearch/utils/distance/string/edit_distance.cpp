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
#include <cmath>
#include <cstdlib>
#include <limits>
#include <optional>
#include <span>
#include <string_view>
#include <type_traits>
#include <utility>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/distance/string/edit_kernels.hpp"
#include "iresearch/utils/distance/string/lanes.hpp"
#include "iresearch/utils/distance/string/pattern_index.hpp"
#include "iresearch/utils/distance/string/scratch.hpp"
#include "iresearch/utils/distance/string/units.hpp"
#include "iresearch/utils/distance/string_distance.hpp"
#include "iresearch/utils/meta/dispatch.hpp"

#pragma clang diagnostic ignored "-Wpsabi"

namespace irs::string_distance {
namespace {

constexpr uint64_t kNoLimit = std::numeric_limits<uint64_t>::max();
constexpr uint64_t kFewEdits = 4;

template<size_t kUnits, typename Unit>
size_t CountUnmatched(std::span<const Unit> a, std::span<const Unit> b,
                      size_t shifts) noexcept {
  if (a.size() < kUnits + shifts || b.size() < kUnits + 2 * shifts) {
    return 0;
  }
  using Units = simd::Vec<WordOf<sizeof(Unit)>, kUnits>;
  const auto units = simd::Load<Units>(a.data() + shifts);
  const auto matches = [&](size_t at) IRS_FORCE_INLINE {
    return units == simd::Load<Units>(b.data() + at);
  };
  const auto count = [](const auto& matched) IRS_FORCE_INLINE {
    return kUnits - static_cast<size_t>(std::popcount(simd::MoveMask(matched)));
  };
  auto matched = matches(shifts);
  if (count(matched) > shifts) {
    for (size_t at = 0; at < shifts; ++at) {
      matched |= matches(at) | matches(2 * shifts - at);
    }
  }
  return count(matched);
}

template<typename Unit>
bool LookUnrelated(std::span<const Unit> a, std::span<const Unit> b) noexcept {
  return CountUnmatched<kBlock>(a, b, kFewEdits) > kFewEdits;
}

template<typename V>
constexpr uint32_t kTopBit = [] {
  if constexpr (std::is_integral_v<V>) {
    return 8 * sizeof(V) - 1;
  } else {
    return 8 * sizeof(simd::Element<V>) - 1;
  }
}();

template<typename V>
IRS_FORCE_INLINE V SubtractBorrow(const V& a, const V& b, V& borrow) noexcept {
  if constexpr (std::is_integral_v<V>) {
    unsigned long long out;
    const V difference = __builtin_subcll(a, b, borrow, &out);
    borrow = out;
    return difference;
  } else {
    const V difference = a - b - borrow;
    borrow = (AndNot(a, b) | AndNot(a ^ b, difference)) >> kTopBit<V>;
    return difference;
  }
}

template<typename V>
struct Deltas {
  V no_rise{};
  V fall{};
};

template<typename V>
struct DeltasCarry {
  V rise = V{} + 1;
  V fall{};
};

template<typename V>
struct Horizontal {
  V zero_diagonal;
  V rise;
};

template<typename V>
IRS_FORCE_INLINE Horizontal<V> Advance(Deltas<V>& vertical, const V& match,
                                       DeltasCarry<V>& carry) noexcept {
  const V match_or_fall = match | vertical.fall;
  const V start = match | carry.fall;
  const V zero =
    ((vertical.no_rise - AndNot(vertical.no_rise, start)) ^ vertical.no_rise) |
    start;
  const V rise = vertical.fall | AndNot(zero, vertical.no_rise);
  const V fall = AndNot(vertical.no_rise, zero);
  const V rise_in = (rise << 1) | carry.rise;
  const V fall_in = (fall << 1) | carry.fall;
  carry = {rise >> kTopBit<V>, fall >> kTopBit<V>};
  vertical.no_rise = AndNot(fall_in, match_or_fall | rise_in);
  vertical.fall = rise_in & match_or_fall;
  return {zero, rise};
}

enum class Swaps : uint8_t {
  None,
  Neighbours,
  Apart,
};

struct CountsDeltas {
  static constexpr bool kReplaces = true;
  static constexpr Swaps kSwaps = Swaps::None;

  template<typename Word>
  struct NarrowDeltas {
    Word rise;
    Word fall = 0;

    explicit NarrowDeltas(size_t outside) noexcept
      : rise{~Word{0} << outside} {}

    IRS_FORCE_INLINE Horizontal<Word> Advance(Word match) noexcept {
      const Word sum = (match & rise) + rise;
      const Word zero = (sum ^ rise) | match | fall;
      const Word no_rise = (sum | rise | match) & ~fall;
      const Word shifted = zero >> 1;
      rise = (zero & rise) | (no_rise & ~shifted);
      fall = shifted & ~no_rise;
      return {zero, ~no_rise};
    }

    static uint64_t MostMisses(uint64_t distance, size_t) noexcept {
      return distance;
    }

    static uint64_t Distance(uint64_t misses, size_t) noexcept {
      return misses;
    }
  };

  template<typename V>
  IRS_FORCE_INLINE static V Count(const Deltas<V>& vertical,
                                  const V& rows) noexcept {
    return __builtin_elementwise_popcount(AndNot(vertical.no_rise, rows)) +
           static_cast<uint8_t>(kWordBits) -
           __builtin_elementwise_popcount(vertical.fall & rows);
  }

  IRS_FORCE_INLINE static uint64_t Distance(size_t, size_t text, uint64_t count,
                                            size_t words) noexcept {
    return text + count - kWordBits * words;
  }

  static uint64_t Largest(size_t pattern, size_t text) noexcept {
    return std::max(pattern, text);
  }
};

struct Levenshtein : CountsDeltas {
  template<typename Word>
  struct Narrow : NarrowDeltas<Word> {
    using NarrowDeltas<Word>::NarrowDeltas;

    IRS_FORCE_INLINE Word Step(Word match) noexcept {
      return this->Advance(match).zero_diagonal;
    }
  };

  template<typename V>
  struct State {
    Deltas<V> vertical;
  };

  template<typename V>
  struct Carry {
    DeltasCarry<V> deltas;
  };

  template<typename V>
  IRS_FORCE_INLINE static void Step(State<V>& state, const V& match, const V&,
                                    Carry<V>& carry) noexcept {
    Advance(state.vertical, match, carry.deltas);
  }
};

struct Damerau : CountsDeltas {
  static constexpr Swaps kSwaps = Swaps::Apart;

  template<typename Word>
  struct Narrow : NarrowDeltas<Word> {
    Word before = 0;
    Word swapped = 0;
    Word awaiting = 0;

    using NarrowDeltas<Word>::NarrowDeltas;

    IRS_FORCE_INLINE Word Step(Word match) noexcept {
      const Word after_deletions =
        before & (((match & ~swapped) << 1) + (this->rise & ~(before | match)));
      const Word swaps = after_deletions | ((awaiting & match) << 1);
      const auto [zero, across_rise] = this->Advance(match | swaps);
      awaiting = (((match >> 1) & ~swaps) | (awaiting & across_rise)) >> 1;
      swapped = swaps >> 1;
      before = match >> 1;
      return zero;
    }
  };

  template<typename V>
  struct State {
    Deltas<V> vertical;
    V match{};
    V swapped{};
    V awaiting{};
  };

  template<typename V>
  struct Carry {
    DeltasCarry<V> deltas;
    V blocked{};
    V opened{};
    V completed{};
  };

  template<typename V>
  IRS_FORCE_INLINE static void Step(State<V>& state, const V& match,
                                    const V& next, Carry<V>& carry) noexcept {
    const V opened = AndNot(state.swapped, match);
    const V busy = state.vertical.no_rise | state.match | match;
    const V after_deletions =
      AndNot(SubtractBorrow(busy, (opened << 1) | carry.opened, carry.blocked),
             state.match);
    const V completed = state.awaiting & match;
    const V swapped = after_deletions | (completed << 1) | carry.completed;
    carry.opened = opened >> kTopBit<V>;
    carry.completed = completed >> kTopBit<V>;
    const auto [zero, rise] =
      Advance(state.vertical, match | swapped, carry.deltas);
    state.awaiting = AndNot(swapped, (match >> 1) | (next << kTopBit<V>)) |
                     (state.awaiting & rise);
    state.match = match;
    state.swapped = swapped;
  }
};

struct Alignment : CountsDeltas {
  static constexpr Swaps kSwaps = Swaps::Neighbours;

  template<typename Word>
  struct Narrow : NarrowDeltas<Word> {
    Word before = 0;
    Word zero = 0;

    using NarrowDeltas<Word>::NarrowDeltas;

    IRS_FORCE_INLINE Word Step(Word match) noexcept {
      const Word swapped = (match << 1) & before & ~zero;
      zero = this->Advance(match | swapped).zero_diagonal;
      before = match >> 1;
      return zero;
    }
  };

  template<typename V>
  struct State {
    Deltas<V> vertical;
    V match{};
    V diagonal_rise{};
  };

  template<typename V>
  struct Carry {
    DeltasCarry<V> deltas;
    V opened{};
  };

  template<typename V>
  IRS_FORCE_INLINE static void Step(State<V>& state, const V& match, const V&,
                                    Carry<V>& carry) noexcept {
    const V opened = state.diagonal_rise & match;
    const V swapped = ((opened << 1) | carry.opened) & state.match;
    const V fall = state.vertical.fall;
    carry.opened = opened >> kTopBit<V>;
    const auto [zero, rise] =
      Advance(state.vertical, match | swapped, carry.deltas);
    state.diagonal_rise = ~(zero | fall);
    state.match = match;
  }
};

struct Lcs {
  static constexpr bool kReplaces = false;
  static constexpr Swaps kSwaps = Swaps::None;

  template<typename Word>
  struct Narrow {
    Word common = 0;

    explicit Narrow(size_t) noexcept {}

    IRS_FORCE_INLINE Word Step(Word match) noexcept {
      const Word added = match & ~common;
      const Word difference = common - added;
      const Word found = difference & (common | match);
      const Word across = common ^ added ^ difference;
      common = found >> 1;
      return found | across;
    }

    static uint64_t MostMisses(uint64_t distance, size_t gap) noexcept {
      return (distance + gap) / 2;
    }

    static uint64_t Distance(uint64_t misses, size_t gap) noexcept {
      return 2 * misses - gap;
    }
  };

  template<typename V>
  struct State {
    V vertical{};
  };

  template<typename V>
  struct Carry {
    V borrow{};
  };

  template<typename V>
  IRS_FORCE_INLINE static void Step(State<V>& state, const V& match, const V&,
                                    Carry<V>& carry) noexcept {
    const V common = state.vertical;
    state.vertical =
      SubtractBorrow(common, AndNot(common, match), carry.borrow) &
      (common | match);
  }

  template<typename V>
  IRS_FORCE_INLINE static V Count(const V& common, const V& rows) noexcept {
    return __builtin_elementwise_popcount(common & rows);
  }

  IRS_FORCE_INLINE static uint64_t Distance(size_t pattern, size_t text,
                                            uint64_t count, size_t) noexcept {
    return pattern + text - 2 * count;
  }

  static uint64_t Largest(size_t pattern, size_t text) noexcept {
    return uint64_t{pattern} + text;
  }
};

template<typename F>
decltype(auto) WithCore(EditMetric metric, F&& f) {
  return Resolve(metric, [&]<EditMetric kMetric> -> decltype(auto) {
    if constexpr (kMetric == EditMetric::Levenshtein) {
      return f.template operator()<Levenshtein>();
    } else if constexpr (kMetric == EditMetric::DamerauLevenshtein) {
      return f.template operator()<Damerau>();
    } else if constexpr (kMetric == EditMetric::Alignment) {
      return f.template operator()<Alignment>();
    } else {
      return f.template operator()<Lcs>();
    }
  });
}

template<typename Core, Isa kIsa, size_t kBytes, typename Pattern>
IRS_FORCE_INLINE void StepLanes(const Pattern& pattern, LaneGroup& group,
                                uint32_t* counts, InterruptBudget& budget) {
  constexpr bool kMany = kBytes == kManyWords;
  using Word = WordOf<kMany ? kWordChunks : kBytes>;
  using V = LaneVec<Word>;
  using State = typename Core::template State<V>;
  using Members = std::array<V, sizeof(State) / sizeof(V)>;
  constexpr size_t kParts = sizeof(Word);
  using States = std::array<State, kParts>;
  constexpr size_t kMostWords = kMany ? Pattern::kMaxUnits / kWordBits : 1;
  const size_t words =
    kMany ? (group.longest_pattern + kWordBits - 1) / kWordBits : 1;
  SDB_ASSERT(words <= kMostWords);
  std::array<Bytes, kMostWords * sizeof(States) / sizeof(Bytes)> memory;
  auto* const states = reinterpret_cast<States*>(memory.data());
  std::fill_n(states, words, States{});
  using Match = Compiled<kIsa, Pattern::template Match<kIsa, Word>>;
  ForEachUnit<kIsa>(
    group, words, budget,
    [&]<bool kAll>(const Bytes* unit, const Bytes& active) IRS_FORCE_INLINE {
      LaneWords<Word> keep;
      if constexpr (!kAll) {
        std::array<Bytes, kParts> bytes;
        bytes.fill(active);
        keep = Widen<Word>(bytes.data());
      }
      std::array<typename Core::template Carry<V>, kParts> carries;
      LaneWords<Word> match;
      Match::Run(pattern, unit, 0, match);
      for (size_t word = 0; word < words; ++word) {
        LaneWords<Word> next{};
        if (word + 1 < words) {
          Match::Run(pattern, unit, word + 1, next);
        }
        for (size_t part = 0; part < kParts; ++part) {
          State& state = states[word][part];
          const auto from = std::bit_cast<Members>(state);
          Core::Step(state, match[part], next[part], carries[part]);
          if constexpr (!kAll) {
            auto to = std::bit_cast<Members>(state);
            for (size_t i = 0; i < to.size(); ++i) {
              to[i] = (to[i] & keep[part]) | AndNot(keep[part], from[i]);
            }
            state = std::bit_cast<State>(to);
          }
        }
        match = next;
      }
    });
  std::fill_n(counts, kLanes, 0);
  for (size_t word = 0; word < words; ++word) {
    const auto rows =
      LowRows<Word>(Remaining(group.pattern_size, word * kWordBits, kWordBits));
    LaneWords<Word> parts;
    for (size_t part = 0; part < kParts; ++part) {
      parts[part] = Core::Count(states[word][part].vertical, rows[part]);
    }
    std::array<uint8_t, kLanes> stored;
    simd::Store(stored.data(), Narrow<Word>(parts));
    for (size_t lane = 0; lane < kLanes; ++lane) {
      counts[lane] += stored[lane];
    }
  }
}

using WideWord = unsigned __int128;

template<typename Word>
constexpr uint64_t kMostNarrow = 8 * sizeof(Word) - 2;

constexpr size_t kUncheckedColumns = size_t{1} << 16;

template<typename Core, typename Word>
struct Band {
  using Narrow = typename Core::template Narrow<Word>;

  size_t rows;
  size_t gap;
  size_t tracked;
  size_t lead;
  uint64_t most_misses;
  Narrow narrow;
  int64_t spare;
  size_t column = 0;

  Band(size_t pattern, size_t text, uint64_t most) noexcept
    : rows{pattern},
      gap{text - pattern},
      tracked{(most - gap + 1) / 2},
      lead{gap + tracked},
      most_misses{Narrow::MostMisses(most, gap)},
      narrow{lead},
      spare{static_cast<int64_t>(most_misses)} {
    SDB_ASSERT(most <= kMostNarrow<Word>);
  }

  bool Exceeds() const noexcept { return spare < 0; }

  uint64_t Distance() const noexcept {
    return Narrow::Distance(most_misses - static_cast<uint64_t>(spare), gap);
  }
};

template<typename Core, typename Word, typename Unit>
IRS_FORCE_INLINE void StepBand(Band<Core, Word>& state,
                               const Heads<Unit>& heads,
                               InterruptBudget& budget) {
  constexpr size_t kBits = 8 * sizeof(Word);
  using Lane = WordOf<sizeof(Unit)>;
  using Units = simd::Vec<Lane, kWordBits>;
  const std::span<const Unit> pattern = heads.pattern;
  const std::span<const Unit> text = heads.text;
  Band<Core, Word> band = state;
  const size_t columns =
    pattern.size() == band.rows
      ? text.size()
      : std::min(text.size(),
                 std::max(pattern.size(), band.tracked) - band.tracked);
  std::array<Unit, 2 * kBits> padded;
  while (band.column < columns && !band.Exceeds()) {
    const size_t row = std::max(band.column, band.lead) - band.lead;
    const Unit* rows = pattern.data() + row;
    size_t end = std::min(columns, band.column + kUncheckedColumns);
    if (row + kBits <= pattern.size()) {
      end = std::min(end, pattern.size() - kBits + band.lead + 1);
    } else {
      const size_t last = std::min(pattern.size(), kBits);
      if (last == kBits) {
        std::copy_n(pattern.end() - kBits, kBits, padded.begin());
      } else {
        absl::c_copy(pattern, padded.begin());
      }
      std::fill_n(padded.begin() + last, kBits, Unit{});
      rows = padded.data() + last - (pattern.size() - row);
    }
    budget.Spend(end - band.column);
    const auto exceeds = [&](size_t outside) IRS_FORCE_INLINE {
      const auto unit = static_cast<Lane>(text[band.column]);
      Word match = 0;
      for (size_t at = 0; at < kBits; at += kWordBits) {
        match |= Word{simd::MoveMask(simd::Load<Units>(rows + at) == unit)}
                 << at;
      }
      const Word zero = band.narrow.Step(match << outside);
      band.spare -=
        static_cast<int64_t>(~static_cast<uint64_t>(zero >> band.tracked) & 1);
      ++band.column;
      return band.Exceeds();
    };
    const size_t inside = std::min(band.lead, end);
    while (band.column < inside && !exceeds(band.lead - band.column)) {
    }
    while (band.column < end && !exceeds(0)) {
      ++rows;
    }
  }
  state = band;
}

template<size_t... kCounts>
struct CountsAxis : Axis<kCounts...> {
  static constexpr size_t Of(size_t words) noexcept {
    return std::bit_floor(
      std::clamp(words, CountsAxis::kKeys.front(), CountsAxis::kKeys.back()));
  }
};

template<Isa kIsa>
struct ColumnsAxis : CountsAxis<4, 8> {};

template<>
struct ColumnsAxis<Isa::Avx512> : CountsAxis<4, 8, 16> {};

template<typename Core>
using WordState = typename Core::template State<uint64_t>;

template<typename Core>
constexpr size_t kMembers = sizeof(WordState<Core>) / sizeof(uint64_t);

template<typename Core>
using BlockStates = std::array<uint64_t*, kMembers<Core>>;

template<typename Core>
IRS_FORCE_INLINE WordState<Core> LoadState(const BlockStates<Core>& states,
                                           size_t block) noexcept {
  std::array<uint64_t, kMembers<Core>> members;
  for (size_t i = 0; i < members.size(); ++i) {
    members[i] = states[i][block];
  }
  return std::bit_cast<WordState<Core>>(members);
}

template<typename Core>
void StepColumn(const BlockStates<Core>& states, const uint64_t* matches,
                size_t first, size_t last) noexcept {
  typename Core::template Carry<uint64_t> carry;
  for (size_t block = first; block <= last; ++block) {
    auto state = LoadState<Core>(states, block);
    Core::Step(state, matches[block], matches[block + 1], carry);
    const auto members =
      std::bit_cast<std::array<uint64_t, kMembers<Core>>>(state);
    for (size_t i = 0; i < members.size(); ++i) {
      states[i][block] = members[i];
    }
  }
}

template<typename Core, size_t kCount>
IRS_FORCE_INLINE void StepColumns(const BlockStates<Core>& states,
                                  const uint64_t* const* matches, size_t first,
                                  size_t last) {
  using V = simd::Vec<uint64_t, kCount>;
  using State = typename Core::template State<V>;
  using Carry = typename Core::template Carry<V>;
  using Members = std::array<V, kMembers<Core>>;
  using CarryMembers = std::array<V, sizeof(Carry) / sizeof(V)>;
  constexpr auto kSequence = std::make_index_sequence<kCount>{};
  const auto diagonal = [&](size_t block) IRS_FORCE_INLINE {
    return [&]<size_t... I>(std::index_sequence<I...>) IRS_FORCE_INLINE {
      return V{*(matches[kCount - 1 - I] + block - (kCount - 1 - I))...};
    }(kSequence);
  };
  const auto shift_in = [&](const V& lanes, uint64_t next) IRS_FORCE_INLINE {
    return [&]<size_t... I>(std::index_sequence<I...>) IRS_FORCE_INLINE {
      return __builtin_shufflevector(lanes, V{} + next, (I + 1)...);
    }(kSequence);
  };
  const auto fresh = std::bit_cast<CarryMembers>(Carry{});
  const auto members = states;
  Members flow{};
  Carry carry;
  V match = diagonal(first);
  const size_t steps = last - first + kCount;
  for (size_t step = 0; step < steps; ++step) {
    const size_t block = first + step;
    const V next = diagonal(block + 1);
    for (size_t i = 0; i < flow.size(); ++i) {
      flow[i] = shift_in(flow[i], members[i][block]);
    }
    auto state = std::bit_cast<State>(flow);
    Core::Step(state, match, next, carry);
    flow = std::bit_cast<Members>(state);
    match = next;
    if (step + 1 < kCount) {
      const V waiting =
        simd::Iota<V>() + static_cast<uint64_t>(step + 1) < V{} + kCount;
      auto lanes = std::bit_cast<CarryMembers>(carry);
      for (size_t i = 0; i < lanes.size(); ++i) {
        lanes[i] = (fresh[i] & waiting) | AndNot(waiting, lanes[i]);
      }
      carry = std::bit_cast<Carry>(lanes);
      continue;
    }
    for (size_t i = 0; i < flow.size(); ++i) {
      simd::Store(members[i] + block + 1 - kCount, flow[i]);
    }
  }
  for (uint64_t* member : members) {
    simd::Store(member + last + 1, V{});
  }
}

constexpr size_t kLeastWaveBytes = 3 * kBlock;
constexpr std::array<uint8_t, 16> kCharacterBytes{1, 1, 1, 1, 1, 1, 1, 1,
                                                  1, 1, 1, 1, 2, 2, 3, 4};

struct Reached {
  int64_t a;
  int64_t b;
};

template<typename Unit>
IRS_FORCE_INLINE int64_t CountEqual(const Unit* a, const Unit* b,
                                    int64_t left) noexcept {
  using Block =
    simd::Vec<WordOf<sizeof(Unit)>, sizeof(simd::U8x32) / sizeof(Unit)>;
  constexpr int64_t kBlockUnits = simd::kLanes<Block>;
  const auto differences = [&](int64_t at) IRS_FORCE_INLINE {
    return uint64_t{
      simd::MoveMask(simd::Load<Block>(a + at) != simd::Load<Block>(b + at))};
  };
  int64_t size = 0;
  for (; size + kBlockUnits <= left; size += kBlockUnits) {
    if (const uint64_t different = differences(size); different != 0) {
      return size + std::countr_zero(different);
    }
  }
  const uint64_t different =
    differences(left - kBlockUnits) >> (size + kBlockUnits - left);
  return different == 0 ? left : size + std::countr_zero(different);
}

template<typename Core>
class PairRun {
 public:
  static constexpr size_t kHeadBlock = 2 * kBlock;
  static constexpr uint64_t kMostInBlock = kHeadBlock / 2;

  IRS_FORCE_INLINE explicit PairRun(duckdb::ClientContext* context,
                                    int32_t searches = 1) noexcept
    : _budget{context},
      _searches{searches},
      _units{context, _inline},
      _table{context, {}},
      _index{context, {}},
      _spare{_inline} {}

  static size_t HeadUnits(uint64_t limit) noexcept {
    const size_t block = limit <= kFewEdits      ? kBlock
                         : limit <= kMostInBlock ? kHeadBlock
                                                 : 0;
    return block + 2 * limit;
  }

  InterruptBudget& Budget() noexcept { return _budget; }

  bool MaySearch() const noexcept { return _searches > 0; }

  static uint64_t SearchCost(uint64_t edits) noexcept {
    return Core::kSwaps == Swaps::Apart ? 2 * edits * edits
                                        : edits * (edits / 4 + 4);
  }

  static uint64_t EditsWithin(uint64_t cost) noexcept {
    const auto root = [](uint64_t square) {
      return static_cast<uint64_t>(std::sqrt(static_cast<double>(square)));
    };
    return Core::kSwaps == Swaps::Apart ? root(cost / 2)
                                        : root(4 * cost + 64) - 8;
  }

  static uint64_t BandCost(uint64_t most, size_t columns) noexcept {
    return (most / kWordBits + 1) * columns;
  }

  struct WavePlan {
    uint64_t last;
    uint64_t hopeless;
  };

  static WavePlan PlanWaves(uint64_t most, uint64_t cost) noexcept {
    const uint64_t all = EditsWithin(7 * cost / 10);
    const bool alone = most <= all;
    const uint64_t last = alone ? most : EditsWithin(cost / 2);
    return {.last = last, .hopeless = alone ? all * all / most : last};
  }

  struct Found {
    uint64_t distance;
    bool settled;
  };

  template<typename Unit>
  Found FindFewEdits(std::span<const Unit> a, std::span<const Unit> b,
                     uint64_t most, uint64_t cost) {
    const auto [shorter, longer] = std::minmax({a.size(), b.size()});
    const Found unknown{.distance = Core::Largest(shorter, longer),
                        .settled = false};
    if (!MaySearch() || SearchCost(longer - shorter) > cost ||
        LookUnrelated(a, b)) {
      return unknown;
    }
    const WavePlan plan = PlanWaves(most, cost);
    if (longer - shorter > plan.last) {
      return unknown;
    }
    Found found = TryWaves<false>(a, b, std::ssize(b) - std::ssize(a),
                                  plan.last, plan.hopeless);
    found.settled &= found.distance <= plan.last || plan.last == most;
    const uint64_t edits = std::min(found.distance, plan.last);
    const uint64_t spared =
      edits == found.distance ? cost : cost * edits / found.distance;
    const uint64_t gain = plan.last == most ? kCertainGain : kLeastGain;
    const bool pays = found.settled && gain * SearchCost(edits) < 2 * spared;
    _searches += pays ? kSearchPays : -1;
    return found;
  }

  template<typename Unit>
  Found SearchBeforeBand(std::span<const Unit> a, std::span<const Unit> b,
                         uint64_t most) {
    if (most > kMostNarrow<WideWord>) {
      _searches = std::max(_searches, 1);
    }
    return FindFewEdits(
      a, b, most,
      BandCost(std::min(most, kFirstBand / 2), std::max(a.size(), b.size())));
  }

  template<typename Unit>
  static bool BlockExceeds(std::span<const Unit> pattern,
                           std::span<const Unit> text,
                           uint64_t limit) noexcept {
    return limit <= kFewEdits
             ? CountUnmatched<kBlock>(pattern, text, limit) > limit
             : limit <= kMostInBlock &&
                 CountUnmatched<kHeadBlock>(pattern, text, limit) > limit;
  }

  template<typename Unit>
  bool Exceeds(std::span<const Unit> pattern, std::span<const Unit> text,
               size_t columns, uint64_t limit) {
    if (BlockExceeds(pattern, text, limit)) {
      return true;
    }
    const auto run = [&]<typename Word> {
      Band<Core, Word> band{pattern.size(), text.size(), limit};
      return BandExceeds(band, Heads<Unit>{pattern, text.first(columns)});
    };
    if (limit <= kMostNarrow<uint64_t>) {
      return run.template operator()<uint64_t>();
    }
    if (limit <= kMostNarrow<WideWord>) {
      return run.template operator()<WideWord>();
    }
    const size_t rows = columns + pattern.size() - text.size();
    return RunBlocks(pattern.first(rows), text.first(columns), limit, limit) >
           limit;
  }

  template<typename Word, typename Unit>
  bool BandExceeds(Band<Core, Word>& band, const Heads<Unit>& heads) {
    Resolve<IsaAxis>(HasAvx512(), [&]<Isa kIsa> {
      Compiled<kIsa, StepBand<Core, Word, Unit>>::Run(band, heads, _budget);
    });
    return band.Exceeds();
  }

  uint64_t Run(TextUnit unit, std::string_view a, std::string_view b,
               uint64_t limit) {
    StripAffixes(unit, a, b);
    if (a.empty() || b.empty()) {
      return CountUnits(unit, a) + CountUnits(unit, b);
    }
    return RunStripped(unit, a, b, limit);
  }

  template<typename Unit>
  uint64_t RunUnits(std::span<const Unit> pattern, std::span<const Unit> text,
                    uint64_t limit) {
    if constexpr (sizeof(Unit) == sizeof(char16_t)) {
      if (limit >= kWordBits) {
        const size_t room = std::max(pattern.size(), text.size()) + kBlock;
        const size_t words = WordsFor<uint8_t>(2 * room);
        const auto block = _units.Reserve(words);
        auto* const memory = reinterpret_cast<char16_t*>(block.data());
        return WithFolded(pattern, text, memory, memory + room / 2,
                          [&](const auto& x, const auto& y) {
                            return RunUnits(x, y, limit, block.subspan(words));
                          });
      }
    }
    return RunUnits(pattern, text, limit, _units.Reserve(0));
  }

  template<bool kCharacters, typename Unit>
  Found TryWaves(std::span<const Unit> a, std::span<const Unit> b, int64_t gap,
                 uint64_t most, uint64_t hopeless) {
    if constexpr (!kCharacters && Core::kSwaps != Swaps::Apart) {
      if (most > kFewEdits && std::max(a.size(), b.size()) <= kMostWaveUnits) {
        return RunWaves(a, b, most, hopeless);
      }
    }
    constexpr int64_t kStep = Core::kReplaces ? 1 : 2;
    const Unit* const x = a.data();
    const Unit* const y = b.data();
    const int64_t x_size = std::ssize(a);
    const int64_t y_size = std::ssize(b);
    const auto next = [](const Unit* text, int64_t at) IRS_FORCE_INLINE {
      if constexpr (kCharacters) {
        return at + kCharacterBytes[text[at] >> 4];
      } else {
        return at + 1;
      }
    };
    const auto are_same = [&](int64_t i, int64_t j) IRS_FORCE_INLINE {
      if (i >= x_size || j >= y_size || x[i] != y[j]) {
        return false;
      }
      return !kCharacters ||
             std::equal(x + i, x + next(x, i), y + j, y + next(y, j));
    };
    const auto extend = [&](const Reached& from,
                            int64_t room) IRS_FORCE_INLINE {
      int64_t size = CountEqual(x + from.a, y + from.b, room);
      if constexpr (kCharacters) {
        while (size != room && utf8_utils::IsContinuation(x[from.a + size])) {
          --size;
        }
      }
      return Reached{.a = from.a + size, .b = from.b + size};
    };
    const auto last = static_cast<int64_t>(most) -
                      ((static_cast<int64_t>(most) ^ gap) & (kStep - 1));
    SDB_ASSERT(std::min(x_size, y_size) >=
               last * (kCharacters ? utf8_utils::kMaxCharSize : 1) +
                 static_cast<int64_t>(sizeof(simd::U8x32)));
    const bool estimates = hopeless != kNoLimit;
    const bool ends_differ = !estimates && x[x_size - 1] != y[y_size - 1];
    int64_t probe = estimates ? std::max(kProbeWaves, last / 6) : last + 1;
    constexpr int64_t kFields = kCharacters ? 2 : 1;
    constexpr bool kSwapsApart = Core::kSwaps == Swaps::Apart;
    constexpr auto diagonals = [](int64_t waves) { return 2 * waves + 3; };
    constexpr auto entries = [diagonals](int64_t waves) {
      return static_cast<size_t>(
        kFields *
        (diagonals(waves) + (kSwapsApart ? (waves + 1) * (waves + 1) : 0)));
    };
    std::array<int64_t, entries(kFewEdits)> few;
    int64_t* memory = few.data();
    if (last <= static_cast<int64_t>(kFewEdits)) {
      std::fill_n(memory, kFields * diagonals(kFewEdits), -1);
    } else {
      memory = WaveTable<Unit>(static_cast<size_t>(kFields * diagonals(last)),
                               entries(last), b.size());
    }
    int64_t* const reached = memory + kFields * (last + 1);
    bool swaps = false;
    const auto swapped_into = [&](int64_t edits) IRS_FORCE_INLINE {
      return memory + kFields * (diagonals(last) + edits * (edits + 1));
    };
    const auto load = [](const int64_t* row,
                         int64_t diagonal) IRS_FORCE_INLINE {
      const int64_t* const from = row + kFields * diagonal;
      return Reached{.a = from[0],
                     .b = kCharacters ? from[1] : from[0] + diagonal};
    };
    const auto store = [](int64_t* row, int64_t diagonal, const Reached& to) {
      row[kFields * diagonal] = to.a;
      if constexpr (kCharacters) {
        row[kFields * diagonal + 1] = to.b;
      }
    };
    const auto swap_later = [&](const Reached& from, int64_t edits,
                                int64_t diagonal) IRS_FORCE_INLINE {
      const int64_t spare = last - edits;
      if (spare == 0 || from.a >= x_size || from.b >= y_size) {
        return;
      }
      int64_t i = next(x, from.a);
      int64_t j = next(y, from.b);
      const auto swap = [&](int64_t cost, int64_t shift) {
        if (!swaps) {
          swaps = true;
          std::fill_n(swapped_into(0), kFields * (last + 1) * (last + 1), -1);
        }
        int64_t* const row = swapped_into(edits + cost);
        if (const int64_t end = next(x, i);
            end > load(row, diagonal + shift).a) {
          store(row, diagonal + shift, {.a = end, .b = next(y, j)});
        }
      };
      if (are_same(i, from.b)) {
        for (int64_t cost = 1; cost <= spare && j < y_size; ++cost) {
          if (are_same(from.a, j)) {
            swap(cost, cost - 1);
            break;
          }
          j = next(y, j);
        }
      } else if (are_same(from.a, j)) {
        for (int64_t cost = 1; cost <= spare && i < x_size; ++cost) {
          if (are_same(i, from.b)) {
            swap(cost, 1 - cost);
            break;
          }
          i = next(x, i);
        }
      }
    };
    const Reached start = extend({.a = 0, .b = 0}, std::min(x_size, y_size));
    if (gap == 0 && start.a == x_size) {
      return {.distance = 0, .settled = true};
    }
    store(reached, 0, start);
    if constexpr (kSwapsApart) {
      swap_later(start, 0, 0);
    }
    for (int64_t edits = 1; edits <= last; ++edits) {
      const int64_t low = std::max(-edits, gap - (last - edits));
      const int64_t high = std::min(edits, gap + (last - edits));
      Reached left = load(reached, low - 1);
      for (int64_t diagonal = low; diagonal <= high; diagonal += kStep) {
        const Reached same = load(reached, diagonal);
        const Reached right = load(reached, diagonal + 1);
        const int64_t end = std::min(x_size, y_size - diagonal);
        Reached best = same;
        if (Core::kReplaces &&
            (!kCharacters ||
             (same.a >= 0 && same.a < x_size && same.b < y_size))) {
          best = {.a = next(x, same.a), .b = next(y, same.b)};
        }
        if constexpr (Core::kSwaps == Swaps::Neighbours) {
          if (same.a >= 0 && are_same(same.a, best.b) &&
              are_same(best.a, same.b)) {
            best = {.a = next(x, best.a), .b = next(y, best.b)};
          }
        }
        if constexpr (kCharacters) {
          if (left.a > best.a && left.b < y_size) {
            best = {.a = left.a, .b = next(y, left.b)};
          }
          if (right.a >= best.a && right.a >= 0 && right.a < x_size) {
            best = {.a = next(x, right.a), .b = right.b};
          }
        } else {
          best.a = std::min(std::max({best.a, left.a, right.a + 1}), end);
          best.b = best.a + diagonal;
        }
        if constexpr (kSwapsApart) {
          if (swaps) {
            const Reached swapped = load(swapped_into(edits), diagonal);
            best = swapped.a > best.a ? swapped : best;
          }
        }
        left = Core::kReplaces ? same : right;
        if (kCharacters && best.a < 0) {
          continue;
        }
        if (edits != last || !ends_differ) {
          best = extend(best, kCharacters
                                ? std::min(x_size - best.a, y_size - best.b)
                                : end - best.a);
        }
        if (diagonal == gap && best.a == x_size) {
          return {.distance = static_cast<uint64_t>(edits), .settled = true};
        }
        if constexpr (kSwapsApart) {
          swap_later(best, edits, diagonal);
        }
        store(reached, diagonal, best);
      }
      _budget.Spend(static_cast<size_t>(last) + b.size() / kBlock);
      if (edits == probe) {
        probe += probe / 2;
        const uint64_t estimate =
          Estimate(static_cast<uint64_t>(edits), 0,
                   Furthest<kFields>(reached, low, high), a.size());
        if (IsHopeless(estimate, hopeless, edits)) {
          return {.distance = estimate, .settled = false};
        }
      }
    }
    return estimates ? Exceeded(most, load(reached, gap).a, a.size())
                     : Found{.distance = most + 1, .settled = true};
  }

 private:
  static constexpr int32_t kSearchPays = 2;
  static constexpr uint64_t kLeastGain = 6;
  static constexpr uint64_t kCertainGain = 3;
  static constexpr uint64_t kFirstBand = 4 * kWordBits;
  static constexpr size_t kWholeTable = 2;
  static constexpr size_t kProbeColumns = 64;
  static constexpr size_t kCheckedColumns = 4;
  static constexpr int64_t kProbeWaves = 4;
  static constexpr size_t kMostWaveUnits = size_t{1} << 30;
  static constexpr size_t kLeastSupplementary = 128;
  static constexpr size_t kMostPlanned = size_t{1} << 15;

  IRS_NO_INLINE uint64_t RunSupplementary(std::string_view a,
                                          std::string_view b, uint64_t limit) {
    const size_t a_room = CountUnits(TextUnit::Character, a) + kDecodeMargin;
    const size_t b_room = CountUnits(TextUnit::Character, b) + kDecodeMargin;
    const size_t decoded = WordsFor<char32_t>(a_room + b_room);
    const size_t words = decoded + WordsFor<char16_t>(a_room + b_room);
    const auto block = _units.Reserve(
      words, words <= kInlineWords
               ? 0
               : PlannedWords<char16_t>(std::max(a_room, b_room)));
    _spare = block.subspan(words);
    auto* const characters = reinterpret_cast<char32_t*>(block.data());
    const auto load = [](std::string_view text, char32_t* out) {
      return LoadUnits(TextUnit::Character, text, out, UnitCodes<char32_t>{});
    };
    auto x = load(a, characters);
    auto y = load(b, characters + a_room);
    if (x.size() > y.size()) {
      std::swap(x, y);
    }
    const size_t gap = y.size() - x.size();
    const uint64_t most = std::min(limit, Core::Largest(x.size(), y.size()));
    if (gap > most) {
      return most + 1;
    }
    const bool narrow = most <= kMostNarrow<uint64_t>;
    std::optional<Found> found;
    if (x.size() >= LeastSupplementary(most)) {
      if (most <= kFewEdits) {
        return TryWaves<false>(x, y, static_cast<int64_t>(gap), most, kNoLimit)
          .distance;
      }
      if (narrow && BlockExceeds(x, y, most)) {
        return most + 1;
      }
      found = SearchBeforeBand(x, y, most);
      if (found->settled) {
        return found->distance;
      }
      if (narrow) {
        return RunBanded(x, y, most, most);
      }
    }
    SupplementaryCodes codes;
    auto* const units = reinterpret_cast<char16_t*>(block.data() + decoded);
    char16_t* const y_units = units + x.size() + kDecodeMargin;
    const auto map = [&](std::span<const char32_t> from, Side side,
                         char16_t* to) {
      for (size_t at = 0; at < from.size() && codes.complete;
           at += kWindowBytes) {
        const size_t size = std::min(kWindowBytes, from.size() - at);
        MapCharacters(from.subspan(at, size), to + at,
                      {.codes = &codes, .side = side});
      }
    };
    map(x, Side::Pattern, units);
    if (!codes.complete) {
      return RunUnits(x, y, limit, _spare, found);
    }
    map(y, Side::Text, y_units);
    return WithFolded({units, x.size()}, {y_units, y.size()}, units, y_units,
                      [&](const auto& s, const auto& t) {
                        return RunUnits(s, t, limit, _spare, found);
                      });
  }

  static size_t LeastSupplementary(uint64_t limit) noexcept {
    return limit <= kMostNarrow<uint64_t> ? kLeastSupplementary
                                          : 2 * kLeastSupplementary;
  }

  IRS_NO_INLINE uint64_t RunStripped(TextUnit unit, std::string_view a,
                                     std::string_view b, uint64_t limit) {
    if (unit == TextUnit::Character &&
        std::min(a.size(), b.size()) >= LeastSupplementary(limit) &&
        (HasSupplementary(a) || HasSupplementary(b))) {
      return RunSupplementary(a, b, limit);
    }
    return WithUnits(
      unit, a, b, _units,
      [](size_t x, size_t y) { return PlannedWords<char16_t>(std::max(x, y)); },
      [&]<typename Unit>(std::span<const Unit> x, std::span<const Unit> y,
                         std::span<uint64_t> spare) {
        return RunUnits(x, y, limit, spare);
      });
  }

  template<typename Unit>
  static size_t PlannedWords(size_t units) noexcept {
    using Rows = MatchRows<Unit>;
    return Rows::TableWords(units) + (units <= kMostPlanned
                                        ? Rows::MostIndexWords(units) +
                                            kMembers<Core> * Rows::Stride(units)
                                        : 0);
  }

  template<typename Unit>
  std::span<uint64_t> Memory(size_t words, size_t units) {
    return words <= _spare.size()
             ? _spare
             : _table.Reserve(std::max(words, PlannedWords<Unit>(units)));
  }

  template<typename Unit>
  uint64_t RunUnits(std::span<const Unit> pattern, std::span<const Unit> text,
                    uint64_t limit, std::span<uint64_t> spare,
                    const std::optional<Found>& searched = {}) {
    _spare = spare;
    if (pattern.size() > text.size()) {
      std::swap(pattern, text);
    }
    if (pattern.empty()) {
      return text.size();
    }
    const uint64_t most =
      std::min(limit, Core::Largest(pattern.size(), text.size()));
    if (text.size() - pattern.size() > most) {
      return most + 1;
    }
    if (pattern.size() <= kWordBits) {
      return RunWord(pattern, text, most);
    }
    const size_t gap = text.size() - pattern.size();
    if (most <= kFewEdits) {
      return TryWaves<false>(pattern, text, static_cast<int64_t>(gap), most,
                             kNoLimit)
        .distance;
    }
    if (BlockExceeds(pattern, text, most)) {
      return most + 1;
    }
    const Found found =
      searched ? *searched : SearchBeforeBand(pattern, text, most);
    if (found.settled) {
      return found.distance;
    }
    if (most <= kMostNarrow<WideWord>) {
      return RunBanded(pattern, text, most, most);
    }
    const uint64_t largest = Core::Largest(pattern.size(), text.size());
    const uint64_t estimate = found.distance;
    const size_t head = 2 * most * pattern.size() / estimate;
    if (most < largest && 2 * head <= pattern.size() &&
        RunBanded(pattern.first(head), text.first(head + gap), most, most) >
          most) {
      return most + 1;
    }
    uint64_t bound = std::min<uint64_t>(most, gap + kFirstBand);
    if (2 * estimate > pattern.size() + text.size()) {
      bound = most;
    } else if (2 * estimate > largest) {
      bound = std::min(most, std::max(bound, estimate));
    }
    return RunBanded(pattern, text, bound, most);
  }

  template<typename Unit>
  IRS_NO_INLINE Found RunWaves(std::span<const Unit> a, std::span<const Unit> b,
                               uint64_t most, uint64_t hopeless) {
    using Lanes = simd::I32x8;
    constexpr auto kAtOnce = static_cast<int32_t>(simd::kLanes<Lanes>);
    constexpr Lanes kCount = {0, 1, 2, 3, 4, 5, 6, 7};
    constexpr int32_t kUnreached = std::numeric_limits<int32_t>::min() / 2;
    constexpr int32_t kStep = Core::kReplaces ? 1 : 2;
    const Unit* const x = a.data();
    const Unit* const y = b.data();
    const auto x_size = static_cast<int32_t>(a.size());
    const auto y_size = static_cast<int32_t>(b.size());
    const int32_t gap = y_size - x_size;
    const int32_t last = static_cast<int32_t>(most) -
                         ((static_cast<int32_t>(most) ^ gap) & (kStep - 1));
    SDB_ASSERT(std::min(x_size, y_size) >=
               last + static_cast<int32_t>(sizeof(simd::U8x32)));
    const size_t length = static_cast<size_t>(2 * (last + kAtOnce) + 3);
    auto* const memory = reinterpret_cast<int32_t*>(
      Memory<Unit>(WordsFor<int32_t>(2 * length), b.size()).data());
    std::fill_n(memory, 2 * length, kUnreached);
    int32_t* now = memory + last + 1;
    int32_t* before = now + length;
    now[0] = static_cast<int32_t>(CountEqual(x, y, std::min(x_size, y_size)));
    if (gap == 0 && now[0] == x_size) {
      return {.distance = 0, .settled = true};
    }
    int32_t probe = std::max(static_cast<int32_t>(kProbeWaves), last / 6);
    for (int32_t edits = 1; edits <= last; ++edits) {
      std::swap(now, before);
      const int32_t low = std::max(-edits, gap - (last - edits));
      const int32_t high = std::min(edits, gap + (last - edits));
      for (int32_t diagonal = low; diagonal <= high; diagonal += kAtOnce) {
        const auto left = simd::Load<Lanes>(before + diagonal - 1);
        const auto same = simd::Load<Lanes>(before + diagonal);
        const auto right = simd::Load<Lanes>(before + diagonal + 1);
        const Lanes ends = __builtin_elementwise_min(
          Lanes{} + x_size, (Lanes{} + (y_size - diagonal)) - kCount);
        const Lanes best =
          __builtin_elementwise_max(__builtin_elementwise_max(left, right + 1),
                                    same + (Core::kReplaces ? 1 : 0));
        simd::Store(now + diagonal, __builtin_elementwise_min(best, ends));
      }
      for (int32_t diagonal = low; diagonal <= high; diagonal += kStep) {
        const Unit* const other = y + diagonal;
        const int32_t end = std::min(x_size, y_size - diagonal);
        if constexpr (Core::kSwaps == Swaps::Neighbours) {
          const int32_t from = before[diagonal];
          if (from >= 0 && from + 1 < end && x[from] == other[from + 1] &&
              x[from + 1] == other[from]) {
            now[diagonal] = std::max(now[diagonal], from + 2);
          }
        }
        const int32_t at = now[diagonal];
        if (at < end && x[at] == other[at]) {
          now[diagonal] =
            at + static_cast<int32_t>(CountEqual(x + at, other + at, end - at));
        }
      }
      if (now[gap] == x_size) {
        return {.distance = static_cast<uint64_t>(edits), .settled = true};
      }
      _budget.Spend(static_cast<size_t>(last) + b.size() / kBlock);
      if (edits == probe) {
        probe += probe / 2;
        const int32_t furthest = *std::max_element(now + low, now + high + 1);
        const uint64_t estimate =
          Estimate(static_cast<uint64_t>(edits), 0,
                   static_cast<size_t>(std::max(furthest, 1)), a.size());
        if (IsHopeless(estimate, hopeless, edits)) {
          return {.distance = estimate, .settled = false};
        }
      }
    }
    return Exceeded(most, now[gap], a.size());
  }

  template<typename Unit>
  IRS_NO_INLINE int64_t* WaveTable(size_t reached, size_t entries,
                                   size_t units) {
    auto* const memory =
      reinterpret_cast<int64_t*>(Memory<Unit>(entries, units).data());
    std::fill_n(memory, reached, -1);
    return memory;
  }

  template<int64_t kFields>
  IRS_NO_INLINE static size_t Furthest(const int64_t* reached, int64_t low,
                                       int64_t high) noexcept {
    int64_t furthest = 1;
    for (int64_t diagonal = low; diagonal <= high; ++diagonal) {
      furthest = std::max(furthest, reached[kFields * diagonal]);
    }
    return static_cast<size_t>(furthest);
  }

  template<typename Unit>
  uint64_t RunBanded(std::span<const Unit> pattern, std::span<const Unit> text,
                     uint64_t bound, uint64_t most) {
    if (most <= kMostNarrow<uint64_t>) {
      return RunNarrow<uint64_t>(pattern, text, most);
    }
    if (most <= kMostNarrow<WideWord>) {
      return RunNarrow<WideWord>(pattern, text, most);
    }
    return RunBlocks(pattern, text, bound, most);
  }

  template<typename Unit>
  uint64_t RunBlocks(std::span<const Unit> pattern, std::span<const Unit> text,
                     uint64_t bound, uint64_t most) {
    using Rows = MatchRows<Unit>;
    const size_t table = Rows::TableWords(text.size());
    const auto front = Memory<Unit>(table, text.size());
    Rows rows{text, front.data()};
    const size_t index = rows.IndexWords();
    const size_t stride = Rows::Stride(text.size());
    const size_t rest = index + kMembers<Core> * stride;
    uint64_t* const memory = table + rest <= front.size()
                               ? front.data() + table
                               : _index.Reserve(rest).data();
    rows.Fill(memory);
    for (size_t i = 0; i < _states.size(); ++i) {
      _states[i] = memory + index + i * stride;
    }
    while (true) {
      const uint64_t found = TryBand(rows, pattern, bound);
      if (found <= bound || bound == most) {
        return found;
      }
      bound = std::min(most, std::max(2 * bound, found));
    }
  }

  template<typename Word, typename Unit>
  uint64_t RunNarrow(std::span<const Unit> pattern, std::span<const Unit> text,
                     uint64_t most) {
    Band<Core, Word> band{pattern.size(), text.size(), most};
    return BandExceeds(band, Heads<Unit>{pattern, text}) ? most + 1
                                                         : band.Distance();
  }

  static bool IsHopeless(uint64_t estimate, uint64_t hopeless,
                         int64_t edits) noexcept {
    const double doubt = 1 / std::sqrt(static_cast<double>(edits));
    return static_cast<double>(estimate) >
           static_cast<double>(hopeless) * (1 + doubt);
  }

  static Found Exceeded(uint64_t most, int64_t reached, size_t size) noexcept {
    const auto column = static_cast<size_t>(std::max<int64_t>(reached, 1));
    return {.distance = std::max(most + 1, Estimate(most, 0, column, size)),
            .settled = true};
  }

  static uint64_t Estimate(uint64_t distance, uint64_t gap, size_t column,
                           size_t columns) noexcept {
    const uint64_t edits = std::max(distance, gap) - gap;
    return gap + edits * columns / column * 9 / 8;
  }

  template<typename Unit>
  uint64_t RunWord(std::span<const Unit> pattern, std::span<const Unit> text,
                   uint64_t most) {
    std::array<Unit, kWordBits> padded{};
    absl::c_copy(pattern, padded.begin());
    const uint64_t rows = ~uint64_t{0} >> (kWordBits - pattern.size());
    const size_t columns_at_once =
      most < Core::Largest(pattern.size(), text.size()) ? kCheckedColumns
                                                        : kUncheckedColumns;
    return Resolve<UnitLanesAxis>(pattern.size(), [&]<size_t kUnits> {
      using Lane = WordOf<sizeof(Unit)>;
      const auto units = simd::Load<simd::Vec<Lane, kUnits>>(padded.data());
      WordState<Core> state;
      size_t column = 0;
      while (true) {
        const size_t end = std::min(text.size(), column + columns_at_once);
        _budget.Spend(end - column);
        for (; column < end; ++column) {
          typename Core::template Carry<uint64_t> carry;
          Core::Step(
            state,
            uint64_t{simd::MoveMask(units == static_cast<Lane>(text[column]))},
            uint64_t{0}, carry);
        }
        const uint64_t distance = Core::Distance(
          pattern.size(), column, Core::Count(state.vertical, rows), 1);
        const size_t left = text.size() - column;
        if (left == 0) {
          return distance;
        }
        if (distance > most + left) {
          return most + 1;
        }
      }
    });
  }

  void ResetStates(size_t stride) noexcept {
    for (uint64_t* const member : _states) {
      std::fill_n(member, stride, 0);
    }
  }

  template<bool kDense, typename Unit>
  void RunColumns(MatchRows<Unit>& rows, std::span<const Unit> text,
                  size_t first, size_t last) {
    const size_t words = last - first + 1;
    Resolve<IsaAxis>(HasAvx512(), [&]<Isa kIsa> {
      using Columns = ColumnsAxis<kIsa>;
      while (text.size() >= Columns::kKeys.front()) {
        Resolve<Columns>(std::min(words, text.size()), [&]<size_t kCount> {
          std::array<const uint64_t*, kCount> matches;
          for (size_t i = 0; i < kCount; ++i) {
            matches[i] = rows.template Load<kDense>(text[i], i, first, last);
          }
          Compiled<kIsa, StepColumns<Core, kCount>>::Run(
            _states, matches.data(), first, last);
          _budget.Spend(words * kCount);
          text = text.subspan(kCount);
        });
      }
    });
    for (const Unit unit : text) {
      StepColumn<Core>(
        _states, rows.template Load<kDense>(unit, 0, first, last), first, last);
      _budget.Spend(words);
    }
  }

  template<typename Unit>
  uint64_t Total(const MatchRows<Unit>& rows, size_t text, size_t first,
                 uint64_t above) const noexcept {
    uint64_t count = above;
    for (size_t block = first; block < rows.Words(); ++block) {
      const size_t left = rows.Size() - block * kWordBits;
      count += CountBlock(block, std::min(left, kWordBits));
    }
    return Core::Distance(rows.Size(), text, count, rows.Words());
  }

  uint64_t CountBlock(size_t block, size_t rows) const noexcept {
    return Core::Count(LoadState<Core>(_states, block).vertical,
                       ~uint64_t{0} >> (kWordBits - rows));
  }

  template<typename Unit>
  uint64_t TryBand(MatchRows<Unit>& rows, std::span<const Unit> text,
                   uint64_t bound) {
    const auto size = static_cast<int64_t>(rows.Size());
    const auto columns = static_cast<int64_t>(text.size());
    const int64_t shift = columns - size;
    constexpr int64_t kRound = Core::kSwaps == Swaps::None ? 0 : 1;
    const int64_t half =
      (static_cast<int64_t>(bound) - std::abs(shift) + kRound) / 2;
    const int64_t low = std::min<int64_t>(0, shift) - half;
    const int64_t high = std::max<int64_t>(0, shift) + half;
    const size_t words = static_cast<size_t>(high - low) / kWordBits + 1;
    const bool whole = bound >= Core::Largest(rows.Size(), text.size());
    const auto at_once = whole && rows.Words() <= kWholeTable
                           ? columns
                           : static_cast<int64_t>(Resolve<IsaAxis>(
                               HasAvx512(), [&]<Isa kIsa> -> size_t {
                                 return ColumnsAxis<kIsa>::Of(words);
                               }));
    ResetStates(MatchRows<Unit>::Stride(rows.Size()));
    rows.Rewind();
    size_t first = 0;
    uint64_t above = 0;
    int64_t probe = whole ? columns + 1 : kProbeColumns;
    for (int64_t column = 0; column < columns;) {
      const int64_t to = std::min(column + at_once, columns);
      const auto top =
        static_cast<size_t>(std::max<int64_t>(0, column - high)) / kWordBits;
      const auto bottom =
        static_cast<size_t>(std::min(size, to - low) - 1) / kWordBits;
      for (; first < top; ++first) {
        above += CountBlock(first, kWordBits);
      }
      Resolve(rows.IsDense(), [&]<bool kDense> IRS_FORCE_INLINE {
        RunColumns<kDense>(rows,
                           text.subspan(static_cast<size_t>(column),
                                        static_cast<size_t>(to - column)),
                           first, bottom);
      });
      column = to;
      if (column < probe) {
        continue;
      }
      probe = column + kProbeColumns;
      const int64_t row = column - shift;
      SDB_ASSERT(row > static_cast<int64_t>(first * kWordBits));
      uint64_t count = above;
      size_t block = first;
      for (auto left = static_cast<size_t>(row) - first * kWordBits; left != 0;
           ++block) {
        const size_t taken = std::min(left, kWordBits);
        count += CountBlock(block, taken);
        left -= taken;
      }
      const uint64_t distance = Core::Distance(
        static_cast<size_t>(row), static_cast<size_t>(column), count, block);
      if (distance > bound) {
        return std::max(bound + 1,
                        Estimate(distance, rows.Size() - text.size(),
                                 static_cast<size_t>(column), text.size()));
      }
    }
    return Total(rows, text.size(), first, above);
  }

  InterruptBudget _budget;
  int32_t _searches;
  std::array<uint64_t, kInlineWords> _inline;
  Scratch _units;
  Scratch _table;
  Scratch _index;
  std::span<uint64_t> _spare;
  BlockStates<Core> _states;
};

template<typename Core, Output kOutput>
class EditKernel {
 public:
  static constexpr bool kStripsAffixes = true;
  static constexpr bool kHasLimits = kOutput != Output::Exact;
  static constexpr bool kFindsEqual = false;
  static constexpr bool kSharesPattern = true;
  static constexpr size_t kMaxUnits = std::numeric_limits<uint32_t>::max();
  static constexpr size_t kLeastLong = 2 * kWordBits + 1;

  EditKernel(const DistanceBatch& batch, const uint64_t* limits, int64_t* out,
             const DistanceCheck<int64_t>& check) noexcept
    : _unit{batch.unit},
      _limits{limits},
      _out{out},
      _check{check},
      _heads{TriesFor(batch.count)},
      _gain{kHeadTry * _heads},
      _pair{batch.context, _heads} {}

  IRS_FORCE_INLINE bool IsTooWide(size_t gap, uint32_t at) noexcept {
    if (kOutput == Output::Answers
          ? static_cast<int64_t>(gap) <= _check.bounds[at]
          : gap <= _limits[at]) {
      return false;
    }
    Store(at, gap);
    return true;
  }

  IRS_FORCE_INLINE bool AreCloseAnyway(size_t a_units, size_t b_units,
                                       uint32_t at) noexcept {
    if (kOutput != Output::Answers || _check.kind == CheckKind::Equal ||
        static_cast<int64_t>(Core::Largest(a_units, b_units)) >
          _check.bounds[at]) {
      return false;
    }
    _check.answers[at] = !_check.negated;
    return true;
  }

  bool AllowsFewEdits(std::string_view a, std::string_view b, size_t a_units,
                      size_t b_units, bool shared, uint32_t at) const noexcept {
    const bool lanes_are_cheap = shared
                                   ? a_units <= kWordBits
                                   : Core::kSwaps == Swaps::Apart &&
                                       std::max(a_units, b_units) <= kWordBits;
    const uint64_t limit = LimitAt(at);
    const size_t shorter = std::min(a_units, b_units);
    return !lanes_are_cheap &&
           std::min(a.size(), b.size()) >= kLeastWaveBytes &&
           SearchIsCheap(limit, shorter, shared);
  }

  void FewEdits(std::string_view a, std::string_view b, size_t a_units,
                size_t b_units, uint32_t at) {
    const auto gap =
      static_cast<int64_t>(b_units) - static_cast<int64_t>(a_units);
    const auto found = _pair.template TryWaves<true>(
      AsBytes(a), AsBytes(b), gap, LimitAt(at), kNoLimit);
    Store(at, found.distance);
  }

  bool SparesCodes(size_t shorter, uint32_t at) const noexcept {
    return shorter >= kLeastLong && LimitAt(at) < kWordBits - 1;
  }

  size_t FirstHead(size_t shorter, uint32_t at) const noexcept {
    const uint64_t limit = LimitAt(at);
    const bool learns = _gain > 0 && RunsBand(limit, shorter);
    if (limit > shorter / 4 || (!learns && _credit <= 0)) {
      return 0;
    }
    const size_t head = PairRun<Core>::HeadUnits(limit);
    if (learns) {
      return std::max<size_t>(head, limit * _reach / kReachSteps);
    }
    const size_t least = RunsBand(limit, shorter)       ? head
                         : limit > kFewEdits            ? 2 * head
                         : Core::kSwaps == Swaps::Apart ? 3 * head
                                                        : 8 * head;
    return least <= shorter ? head : 0;
  }

  template<typename Decode>
  IRS_FORCE_INLINE bool HeadExceedsLimit(const Heads<char16_t>& heads,
                                         size_t pattern, size_t text,
                                         bool shared, uint32_t at,
                                         const Decode& decode) {
    const uint64_t limit = LimitAt(at);
    if (!RunsBand(limit, pattern)) {
      const size_t gap = text - pattern;
      const size_t reached =
        std::min(heads.pattern.size() + gap, heads.text.size());
      return reached > gap && ExceedsLimit(heads.pattern.first(reached - gap),
                                           heads.text.first(reached), at);
    }
    if (PairRun<Core>::BlockExceeds(heads.pattern, heads.text, limit)) {
      _credit += kSettledGain;
      _reach -= _reach / 4;
    } else if (!BandExceedsLimit(heads, pattern, text, limit, shared, decode)) {
      return false;
    }
    Store(at, limit + 1);
    return true;
  }

  template<typename Unit>
  IRS_FORCE_INLINE bool ExceedsLimit(std::span<const Unit> pattern,
                                     std::span<const Unit> text, uint32_t at) {
    const uint64_t limit = LimitAt(at);
    const bool exceeds =
      limit <= kFewEdits  ? PairRun<Core>::BlockExceeds(pattern, text, limit)
      : limit < kWordBits ? _pair.Exceeds(pattern, text, text.size(), limit)
                          : _pair.RunUnits(pattern, text, limit) > limit;
    if (!exceeds) {
      _credit -= kHeadCost;
      return false;
    }
    _credit += kSettledGain;
    Store(at, limit + 1);
    return true;
  }

  template<typename Unit>
  IRS_FORCE_INLINE bool Settles(std::span<const Unit> a,
                                std::span<const Unit> b, bool shared,
                                uint32_t at) {
    const size_t longer = std::max(a.size(), b.size());
    const bool is_short = longer <= kWordBits;
    if (is_short && _credit <= 0) {
      return false;
    }
    if (AreCloseAnyway(a.size(), b.size(), at)) {
      _credit += kSettledGain;
      return true;
    }
    _credit -= kLengthCost;
    const uint64_t limit = LimitAt(at);
    const bool is_large = longer < kLeastLong && limit >= longer / 4;
    if (limit > kFewEdits && (is_short || is_large)) {
      return false;
    }
    return a.size() <= b.size() ? SettlesEarly(a, b, shared, at)
                                : SettlesEarly(b, a, shared, at);
  }

  template<typename Unit>
  bool SettlesBeforeLanes(std::span<const Unit> pattern,
                          std::span<const Unit> text, bool shared,
                          uint32_t at) {
    const bool searches = pattern.size() >= kLeastLong && _pair.MaySearch();
    const bool looks_at_head = kOutput != Output::Exact && _heads > 0;
    if (!searches && !looks_at_head) {
      return false;
    }
    const uint64_t most =
      std::min(LimitAt(at), Core::Largest(pattern.size(), text.size()));
    const uint64_t cost =
      LaneRows(pattern.size()) * text.size() / RowsPerColumn(shared);
    if (searches) {
      const auto found = _pair.FindFewEdits(pattern, text, most, cost);
      if (found.settled) {
        Store(at, found.distance);
        return true;
      }
    }
    const size_t head =
      std::min<size_t>(pattern.size(), cost / PairRun<Core>::BandCost(most, 1));
    if (!looks_at_head || most >= head) {
      return false;
    }
    const size_t gap = text.size() - pattern.size();
    if (_pair.Exceeds(pattern, text, head + gap, most)) {
      ++_heads;
      Store(at, most + 1);
      return true;
    }
    _heads -= kHeadFails;
    return false;
  }

  void OneEmpty(uint32_t at, size_t units) noexcept { Store(at, units); }

  void BothEqual(uint32_t at) noexcept { Store(at, 0); }

  void Pair(std::string_view a, std::string_view b, uint32_t at) {
    Store(at, _pair.Run(_unit, a, b, LimitAt(at)));
  }

  template<typename Pattern>
  void Group(const Pattern& pattern, LaneGroup& group) {
    const size_t words = (group.longest_pattern + kWordBits - 1) / kWordBits;
    std::array<uint32_t, kLanes> counts;
    Resolve<IsaAxis>(HasAvx512(), [&]<Isa kIsa> {
      Resolve<LaneShapeAxis>(group.longest_pattern, [&]<size_t kBytes> {
        Compiled<kIsa, StepLanes<Core, kIsa, kBytes, Pattern>>::Run(
          pattern, group, counts.data(), _pair.Budget());
      });
    });
    std::array<uint64_t, kLanes> distances;
    for (size_t lane = 0; lane < kLanes; ++lane) {
      distances[lane] = Core::Distance(
        group.pattern_size[lane], group.text_size[lane], counts[lane], words);
    }
    const auto check = _check;
    for (size_t lane = 0; lane < group.count; ++lane) {
      if constexpr (kOutput == Output::Answers) {
        Answer(check, group.at[lane], distances[lane]);
      } else {
        Store(group.at[lane], distances[lane]);
      }
    }
  }

 private:
  static constexpr int64_t kHeadTry = int64_t{1} << 14;
  static constexpr size_t kReachSteps = 16;
  static constexpr int32_t kFirstCredit = 128;
  static constexpr int32_t kLengthCost = 1;
  static constexpr int32_t kHeadCost = 5;
  static constexpr int32_t kSettledGain = 16;
  static constexpr int32_t kHeadFails = 4;

  static bool RunsBand(uint64_t limit, size_t shorter) noexcept {
    return shorter > kWordBits && limit > kFewEdits &&
           limit <= kMostNarrow<uint64_t>;
  }

  static bool SearchIsCheap(uint64_t limit, size_t shorter,
                            bool shared) noexcept {
    return limit <= kFewEdits ||
           (limit < kWordBits && (shared ? 16 : 8) * limit * limit <= shorter);
  }

  static uint64_t CellsWithoutHead(size_t pattern, size_t text, uint64_t limit,
                                   bool shared) noexcept {
    constexpr uint64_t kSearchStart = 40;
    const size_t rows = RowsPerColumn(shared);
    const uint64_t search =
      kSearchStart + 3 * PairRun<Core>::SearchCost(limit) / 2 +
      text / (SearchIsCheap(limit, pattern, shared) ? 64 : 7);
    return std::min<uint64_t>(std::min(LaneRows(pattern), rows) * text,
                              search * rows);
  }

  template<typename Decode>
  IRS_NO_INLINE bool BandExceedsLimit(const Heads<char16_t>& heads,
                                      size_t pattern, size_t text,
                                      uint64_t limit, bool shared,
                                      const Decode& decode) {
    const bool guesses = !LookUnrelated(heads.pattern, heads.text);
    if (guesses) {
      _credit -= kHeadCost;
      if (_gain <= 0) {
        return false;
      }
    }
    const size_t gap = text - pattern;
    const size_t rows = RowsPerColumn(shared);
    const uint64_t cells = CellsWithoutHead(pattern, text, limit, shared);
    Band<Core, uint64_t> band{pattern, text, limit};
    size_t column = 0;
    bool exceeds = _pair.BandExceeds(band, heads);
    while (!exceeds && band.column != column) {
      column = band.column;
      const uint64_t edits = band.Distance() - gap;
      const uint64_t allowed = limit - gap - edits + 1;
      if (allowed * column >
          edits * std::min<uint64_t>(cells / rows, text - column)) {
        break;
      }
      exceeds = _pair.BandExceeds(band, decode(2 * column));
    }
    if (guesses) {
      _gain += static_cast<int64_t>(exceeds ? cells : 0) -
               static_cast<int64_t>((band.column + band.column / 5) * rows);
    } else {
      _credit += exceeds ? kSettledGain : -kHeadCost;
    }
    if (exceeds) {
      _reach = column == 0 ? _reach - (_reach != 0)
                           : band.column * kReachSteps / limit;
    }
    return exceeds;
  }

  static size_t LaneRows(size_t pattern) noexcept {
    return (pattern + kWordBits - 1) / kWordBits * kWordBits;
  }

  static size_t RowsPerColumn(bool shared) noexcept {
    constexpr size_t kPairRows = Core::kSwaps == Swaps::None    ? 160
                                 : Core::kSwaps == Swaps::Apart ? 256
                                                                : 224;
    return shared ? (HasAvx512() ? 352 : 256) : (HasAvx512() ? kPairRows : 144);
  }

  static bool LanesWin(size_t pattern, size_t text, uint64_t limit,
                       bool shared) noexcept {
    if (text < kLeastLong) {
      return shared || Core::kSwaps != Swaps::None || HasAvx512();
    }
    const uint64_t most = std::min(limit, Core::Largest(pattern, text));
    return (shared || pattern <= LanePatterns::kMaxUnits) &&
           LaneRows(pattern) <=
             PairRun<Core>::BandCost(most, RowsPerColumn(shared));
  }

  template<typename Unit>
  IRS_NO_INLINE bool SettlesEarly(std::span<const Unit> pattern,
                                  std::span<const Unit> text, bool shared,
                                  uint32_t at) {
    const uint64_t limit = LimitAt(at);
    const bool few = limit <= kFewEdits;
    if (few && _credit > 0 && ExceedsLimit(pattern, text, at)) {
      return true;
    }
    if (text.size() <= kWordBits) {
      return false;
    }
    if (few) {
      const auto gap = static_cast<int64_t>(text.size() - pattern.size());
      const auto found =
        _pair.template TryWaves<false>(pattern, text, gap, limit, kNoLimit);
      Store(at, found.distance);
      return true;
    }
    if (LanesWin(pattern.size(), text.size(), limit, shared)) {
      if (pattern.size() >= kLeastLong) {
        return SettlesBeforeLanes(pattern, text, shared, at);
      }
      if (limit >= text.size() / 4) {
        return false;
      }
      const bool in_block = shared && limit <= PairRun<Core>::kMostInBlock;
      if (_credit <= 0 || !LookUnrelated(pattern, text) ||
          (in_block && !_pair.BlockExceeds(pattern, text, limit))) {
        _credit -= kHeadCost;
        return Core::kSwaps == Swaps::None &&
               SettlesBeforeLanes(pattern, text, shared, at);
      }
      _credit += kSettledGain;
      if (in_block) {
        Store(at, limit + 1);
        return true;
      }
    }
    Store(at, _pair.RunUnits(pattern, text, limit));
    return true;
  }

  uint64_t LimitAt(uint32_t at) const noexcept {
    if constexpr (kOutput == Output::Answers) {
      return static_cast<uint64_t>(std::max<int64_t>(_check.bounds[at], 0));
    } else {
      return kOutput == Output::Limited ? _limits[at] : kNoLimit;
    }
  }

  IRS_FORCE_INLINE static void Answer(const DistanceCheck<int64_t>& check,
                                      uint32_t at, uint64_t distance) noexcept {
    const auto exact = static_cast<int64_t>(distance);
    const int64_t bound = check.bounds[at];
    check.answers[at] =
      (check.kind == CheckKind::Equal ? exact == bound : exact <= bound) !=
      check.negated;
  }

  IRS_FORCE_INLINE void Store(uint32_t at, uint64_t distance) noexcept {
    if constexpr (kOutput == Output::Answers) {
      Answer(_check, at, distance);
    } else {
      const uint64_t limit = LimitAt(at);
      _out[at] = static_cast<int64_t>(distance > limit ? limit + 1 : distance);
    }
  }

  const TextUnit _unit;
  const uint64_t* const _limits;
  int64_t* const _out;
  const DistanceCheck<int64_t> _check;
  int32_t _credit = kFirstCredit;
  int32_t _heads;
  size_t _reach = 0;
  int64_t _gain;
  PairRun<Core> _pair;
};

}  // namespace

int64_t KernelDistance(EditMetric metric, TextUnit unit, std::string_view a,
                       std::string_view b, uint64_t limit) {
  if (unit != TextUnit::Character &&
      std::max(a.size(), b.size()) - std::min(a.size(), b.size()) > limit) {
    return static_cast<int64_t>(limit + 1);
  }
  return WithCore(metric, [&]<typename Core> {
    const uint64_t distance = PairRun<Core>{nullptr}.Run(unit, a, b, limit);
    return static_cast<int64_t>(distance > limit ? limit + 1 : distance);
  });
}

void KernelDistances(EditMetric metric, const DistanceBatch& batch,
                     const uint64_t* limits, int64_t* out) {
  WithCore(metric, [&]<typename Core> {
    Resolve(limits, [&]<bool kLimited> {
      EditKernel<Core, kLimited ? Output::Limited : Output::Exact> kernel{
        batch, limits, out, {}};
      RunLanes(kernel, batch);
    });
  });
}

void CheckDistances(EditMetric metric, const DistanceBatch& batch,
                    const DistanceCheck<int64_t>& check) {
  WithCore(metric, [&]<typename Core> {
    EditKernel<Core, Output::Answers> kernel{batch, nullptr, nullptr, check};
    RunLanes(kernel, batch);
  });
}

}  // namespace irs::string_distance
