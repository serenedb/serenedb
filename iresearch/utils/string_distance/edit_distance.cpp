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
#include <span>
#include <string_view>
#include <type_traits>
#include <utility>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/simd.hpp"
#include "iresearch/utils/string_distance.hpp"
#include "iresearch/utils/string_distance/edit_kernels.hpp"
#include "iresearch/utils/string_distance/lanes.hpp"
#include "iresearch/utils/string_distance/pattern_index.hpp"
#include "iresearch/utils/string_distance/scratch.hpp"
#include "iresearch/utils/string_distance/units.hpp"

#pragma clang diagnostic ignored "-Wpsabi"

namespace irs::string_distance {
namespace {

constexpr uint64_t kNoLimit = std::numeric_limits<uint64_t>::max();
constexpr uint64_t kFewEdits = 4;

template<typename Unit>
size_t CountUnmatched(std::span<const Unit> a, std::span<const Unit> b,
                      size_t shifts) noexcept {
  if (a.size() < kBlock + shifts || b.size() < kBlock + 2 * shifts) {
    return 0;
  }
  const auto units = simd::Load<UnitBlock<Unit>>(a.data() + shifts);
  const auto matches = [&](size_t at) IRS_FORCE_INLINE {
    return uint32_t{
      simd::MoveMask(units == simd::Load<UnitBlock<Unit>>(b.data() + at))};
  };
  uint32_t matched = matches(shifts);
  if (kBlock - static_cast<size_t>(std::popcount(matched)) > shifts) {
    for (size_t at = 0; at < shifts; ++at) {
      matched |= matches(at) | matches(2 * shifts - at);
    }
  }
  return kBlock - static_cast<size_t>(std::popcount(matched));
}

template<typename Unit>
bool LookUnrelated(std::span<const Unit> a, std::span<const Unit> b) noexcept {
  return CountUnmatched(a, b, kFewEdits) > kFewEdits;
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

struct CountsDeltas {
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
  static constexpr bool kReplaces = true;

  struct Narrow {
    uint64_t rise;
    uint64_t fall = 0;

    explicit Narrow(size_t outside) noexcept : rise{~uint64_t{0} << outside} {}

    IRS_FORCE_INLINE uint64_t Step(uint64_t match) noexcept {
      const uint64_t start = match | fall;
      const uint64_t zero = (((start & rise) + rise) ^ rise) | start;
      const uint64_t across_rise = fall | ~(zero | rise);
      const uint64_t across_fall = zero & rise;
      const uint64_t shifted = zero >> 1;
      rise = across_fall | ~(shifted | across_rise);
      fall = shifted & across_rise;
      return zero;
    }

    static uint64_t MostMisses(uint64_t distance, size_t) noexcept {
      return distance;
    }

    static uint64_t Distance(uint64_t misses, size_t) noexcept {
      return misses;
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

  struct Narrow {
    uint64_t common = 0;

    explicit Narrow(size_t) noexcept {}

    IRS_FORCE_INLINE uint64_t Step(uint64_t match) noexcept {
      const uint64_t added = match & ~common;
      const uint64_t difference = common - added;
      const uint64_t found = difference & (common | match);
      const uint64_t across = common ^ added ^ difference;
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

template<typename Core>
concept Bounded = requires { typename Core::Narrow; };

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
  using Match = Compiled<kIsa, Pattern::template Match<Word>>;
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

template<bool kCharacters, typename F>
uint64_t CountFewEdits(std::string_view a, std::string_view b, int64_t gap,
                       int64_t most, F&& exceeds) noexcept {
  struct Reached {
    int64_t a = -1;
    int64_t b = -1;
  };
  SDB_ASSERT(std::min(a.size(), b.size()) >= kLeastWaveBytes);
  const uint8_t* const x = AsBytes(a).data();
  const uint8_t* const y = AsBytes(b).data();
  const int64_t x_size = std::ssize(a);
  const int64_t y_size = std::ssize(b);
  const auto next = [](const uint8_t* text, int64_t at) IRS_FORCE_INLINE {
    const uint8_t lead = text[at];
    return kCharacters ? at + 1 + (lead >= 0xC0) + (lead >= 0xE0) +
                           (lead >= kFourByteLead)
                       : at + 1;
  };
  const auto extend = [&](Reached from) IRS_FORCE_INLINE {
    using Block = simd::U8x32;
    constexpr int64_t kStep = sizeof(Block);
    const auto differences = [&](int64_t at) IRS_FORCE_INLINE {
      return uint64_t{simd::MoveMask(simd::Load<Block>(x + from.a + at) !=
                                     simd::Load<Block>(y + from.b + at))};
    };
    const int64_t left = std::min(x_size - from.a, y_size - from.b);
    int64_t size = 0;
    uint64_t different = 0;
    for (; size + kStep <= left; size += kStep) {
      different = differences(size);
      if (different != 0) {
        break;
      }
    }
    if (different == 0) {
      different = differences(left - kStep) >> (size + kStep - left);
      if (different == 0) {
        return Reached{.a = from.a + left, .b = from.b + left};
      }
    }
    size += std::countr_zero(different);
    while (kCharacters && utf8_utils::IsContinuation(x[from.a + size])) {
      --size;
    }
    return Reached{.a = from.a + size, .b = from.b + size};
  };
  const uint32_t start =
    simd::MoveMask(simd::Load<simd::U8x16>(x) != simd::Load<simd::U8x16>(y));
  if (start != 0 && exceeds(static_cast<size_t>(std::countr_zero(start)))) {
    return static_cast<uint64_t>(most) + 1;
  }
  std::array<Reached, 2 * kFewEdits + 3> memory;
  Reached* const reached = memory.data() + kFewEdits + 1;
  reached[0] = extend({.a = 0, .b = 0});
  if (reached[0].a == x_size && reached[0].b == y_size) {
    return 0;
  }
  for (int64_t edits = 1; edits <= most; ++edits) {
    const int64_t low = std::max(-edits, gap - (most - edits));
    const int64_t high = std::min(edits, gap + (most - edits));
    Reached left = reached[low - 1];
    for (int64_t diagonal = low; diagonal <= high; ++diagonal) {
      const Reached same = reached[diagonal];
      const Reached right = reached[diagonal + 1];
      Reached best = same;
      if (same.a >= 0 && same.a < x_size && same.b < y_size) {
        best = {.a = next(x, same.a), .b = next(y, same.b)};
      }
      if (left.a > best.a && left.b < y_size) {
        best = {.a = left.a, .b = next(y, left.b)};
      }
      if (right.a >= best.a && right.a >= 0 && right.a < x_size) {
        best = {.a = next(x, right.a), .b = right.b};
      }
      if (best.a >= 0) {
        best = extend(best);
        if (best.a == x_size && best.b == y_size) {
          return static_cast<uint64_t>(edits);
        }
        reached[diagonal] = best;
      }
      left = same;
    }
  }
  return static_cast<uint64_t>(most) + 1;
}

template<typename Core>
class PairRun {
 public:
  explicit PairRun(duckdb::ClientContext* context) noexcept
    : _budget{context},
      _units{context, _inline},
      _table{context, {}},
      _index{context, {}},
      _spare{_inline} {}

  static size_t HeadUnits(uint64_t limit) noexcept {
    return kBlock + 2 * limit;
  }

  InterruptBudget& Budget() noexcept { return _budget; }

  template<typename Unit>
  bool Exceeds(std::span<const Unit> pattern, std::span<const Unit> text,
               uint64_t limit) {
    if (limit <= kFewEdits) {
      return CountUnmatched(pattern, text, limit) > limit;
    }
    if constexpr (Bounded<Core>) {
      return RunBanded(pattern, text, limit, limit) > limit;
    } else {
      return false;
    }
  }

  uint64_t Run(TextUnit unit, std::string_view a, std::string_view b,
               uint64_t limit) {
    StripAffixes(unit, a, b);
    if (a.empty() || b.empty()) {
      return CountUnits(unit, a) + CountUnits(unit, b);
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

 private:
  static constexpr uint64_t kFirstBand = 4 * kWordBits;
  static constexpr size_t kProbeColumns = 64;
  static constexpr size_t kCheckedColumns = 4;
  static constexpr size_t kWordColumns = size_t{1} << 16;
  static constexpr double kWavesPerRoot = 1.5;
  static constexpr int64_t kProbeWaves = 8;
  static constexpr size_t kWindowColumns = 128;
  static constexpr size_t kMostPlanned = size_t{1} << 15;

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
                    uint64_t limit, std::span<uint64_t> spare) {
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
    if constexpr (Bounded<Core>) {
      return RunBounded(pattern, text, most);
    } else {
      return RunBlocks(pattern, text, most, most);
    }
  }

  template<typename Unit>
  uint64_t RunBounded(std::span<const Unit> pattern, std::span<const Unit> text,
                      uint64_t most) {
    const size_t gap = text.size() - pattern.size();
    const auto exceeds = [&](size_t head) {
      return 2 * head <= pattern.size() &&
             Exceeds(pattern.first(head), text.first(head + gap), most);
    };
    if (most <= kFewEdits) {
      if constexpr (sizeof(Unit) == 1 && Core::kReplaces) {
        const auto view = [](std::span<const Unit> units) {
          return std::string_view{reinterpret_cast<const char*>(units.data()),
                                  units.size()};
        };
        _budget.Spend(text.size() / kWordChunks);
        return CountFewEdits<false>(
          view(pattern), view(text), static_cast<int64_t>(gap),
          static_cast<int64_t>(most), [&](size_t from) IRS_FORCE_INLINE {
            const size_t head = HeadUnits(most);
            return CountUnmatched(pattern.subspan(from).first(head),
                                  text.subspan(from).first(head + gap),
                                  most) > most;
          });
      }
      return exceeds(HeadUnits(most)) ? most + 1
                                      : TryWaves(pattern, text, most, kNoLimit);
    }
    if (most < kWordBits) {
      if (pattern.size() < 2 * kWindowColumns) {
        return RunNarrow(pattern, text, most);
      }
      if (exceeds(std::max(HeadUnits(most), kWindowColumns))) {
        return most + 1;
      }
    }
    const uint64_t largest = Core::Largest(pattern.size(), text.size());
    uint64_t bound = std::min<uint64_t>(most, gap + kFirstBand);
    uint64_t estimate = largest;
    const auto waves = static_cast<uint64_t>(
      kWavesPerRoot * std::sqrt(static_cast<double>(text.size())));
    if (gap <= waves && !LookUnrelated(pattern, text)) {
      const uint64_t last = std::min(most, waves);
      estimate = TryWaves(pattern, text, last, 2 * last);
      if (estimate <= std::min(most + 1, waves)) {
        return estimate;
      }
    }
    if (2 * estimate > pattern.size() + text.size()) {
      bound = most;
    } else if (2 * estimate > largest) {
      bound = std::min(most, std::max(bound, estimate));
    }
    if (most < largest && exceeds(2 * most * pattern.size() / estimate)) {
      return most + 1;
    }
    return most <= waves ? TryWaves(pattern, text, most, kNoLimit)
                         : RunBanded(pattern, text, bound, most);
  }

  template<typename Unit>
  uint64_t RunBanded(std::span<const Unit> pattern, std::span<const Unit> text,
                     uint64_t bound, uint64_t most) {
    return most < kWordBits ? RunNarrow(pattern, text, most)
                            : RunBlocks(pattern, text, bound, most);
  }

  template<typename Unit>
  uint64_t TryWaves(std::span<const Unit> pattern, std::span<const Unit> text,
                    uint64_t most, uint64_t hopeless) {
    constexpr int64_t kStep = Core::kReplaces ? 1 : 2;
    const int64_t gap = std::ssize(text) - std::ssize(pattern);
    const auto last = static_cast<int64_t>(most - (most - gap) % kStep);
    const auto entries = static_cast<size_t>(2 * last + 3);
    auto* reached =
      reinterpret_cast<int64_t*>(Memory<Unit>(entries, text.size()).data());
    std::fill_n(reached, entries, std::numeric_limits<int32_t>::min());
    reached += last + 1;
    reached[0] = -(kStep % 2);
    for (int64_t edits = 0; edits <= last; ++edits) {
      const int64_t low = std::max(-edits, gap - (last - edits));
      const int64_t high = std::min(edits, gap + (last - edits));
      int64_t left = reached[low - 1];
      int64_t furthest = 1;
      size_t equal = 0;
      for (int64_t diagonal = low; diagonal <= high; diagonal += kStep) {
        const int64_t same = reached[diagonal];
        const int64_t right = reached[diagonal + 1];
        const int64_t from =
          std::min(std::max({same + kStep % 2, left, right + 1}),
                   std::min(std::ssize(pattern), std::ssize(text) - diagonal));
        const size_t run =
          CommonPrefix(pattern.subspan(static_cast<size_t>(from)),
                       text.subspan(static_cast<size_t>(from + diagonal)));
        const int64_t row = from + static_cast<int64_t>(run);
        if (diagonal == gap && row == std::ssize(pattern)) {
          return static_cast<uint64_t>(edits);
        }
        reached[diagonal] = row;
        left = Core::kReplaces ? same : right;
        furthest = std::max(furthest, row);
        equal += run;
      }
      _budget.Spend(static_cast<size_t>(high - low) + equal / kBlock);
      if (edits >= kProbeWaves) {
        const uint64_t estimate =
          Estimate(static_cast<uint64_t>(edits), 0,
                   static_cast<size_t>(furthest), pattern.size());
        if (estimate > hopeless) {
          return estimate;
        }
      }
    }
    return most + 1;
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
    if constexpr (Bounded<Core>) {
      while (true) {
        const uint64_t found = TryBand(rows, pattern, bound);
        if (found <= bound || bound == most) {
          return found;
        }
        bound = std::min(most, std::max(2 * bound, found));
      }
    } else {
      ResetStates(stride);
      RunColumns(rows, pattern, 0, rows.Words() - 1);
      return Total(rows, pattern.size(), 0, 0);
    }
  }

  template<typename Unit>
  uint64_t RunNarrow(std::span<const Unit> pattern, std::span<const Unit> text,
                     uint64_t most) {
    using Lane = WordOf<sizeof(Unit)>;
    SDB_ASSERT(most < kWordBits);
    const size_t gap = text.size() - pattern.size();
    const size_t tracked = (most - gap) / 2;
    const size_t lead = gap + tracked;
    using Narrow = typename Core::Narrow;
    const uint64_t most_misses = Narrow::MostMisses(most, gap);
    Narrow narrow{lead};
    uint64_t misses = 0;
    for (size_t column = 0; column < text.size();) {
      const size_t end = std::min(text.size(), column + kWindowColumns);
      std::array<Unit, kWindowColumns + kWordBits> window{};
      const size_t outside = std::max(lead, column) - column;
      const auto inner = pattern.subspan(column + outside - lead);
      absl::c_copy(inner.first(std::min(inner.size(), window.size() - outside)),
                   window.begin() + outside);
      _budget.Spend(end - column);
      for (const Unit* rows = window.data(); column < end; ++column, ++rows) {
        const uint64_t inside = ~uint64_t{0}
                                << (std::max(lead, column) - column);
        const uint64_t match =
          inside & simd::MoveMask(simd::Load<simd::Vec<Lane, kWordBits>>(
                                    rows) == static_cast<Lane>(text[column]));
        misses += ~(narrow.Step(match) >> tracked) & 1;
        if (misses > most_misses) {
          return most + 1;
        }
      }
    }
    return Narrow::Distance(misses, gap);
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
                                                        : kWordColumns;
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

  template<typename Unit>
  void RunColumns(MatchRows<Unit>& rows, std::span<const Unit> text,
                  size_t first, size_t last) {
    const size_t words = last - first + 1;
    Resolve<IsaAxis>(HasAvx512(), [&]<Isa kIsa> {
      using Columns = ColumnsAxis<kIsa>;
      while (text.size() >= Columns::kKeys.front()) {
        Resolve<Columns>(std::min(words, text.size()), [&]<size_t kCount> {
          std::array<const uint64_t*, kCount> matches;
          for (size_t i = 0; i < kCount; ++i) {
            matches[i] = rows.Load(text[i], i);
          }
          Compiled<kIsa, StepColumns<Core, kCount>>::Run(
            _states, matches.data(), first, last);
          _budget.Spend(words * kCount);
          text = text.subspan(kCount);
        });
      }
    });
    for (const Unit unit : text) {
      StepColumn<Core>(_states, rows.Load(unit, 0), first, last);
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
    const int64_t half = (static_cast<int64_t>(bound) - std::abs(shift)) / 2;
    const int64_t low = std::min<int64_t>(0, shift) - half;
    const int64_t high = std::max<int64_t>(0, shift) + half;
    const size_t words = static_cast<size_t>(high - low) / kWordBits + 1;
    const auto at_once = static_cast<int64_t>(Resolve<IsaAxis>(
      HasAvx512(),
      [&]<Isa kIsa> -> size_t { return ColumnsAxis<kIsa>::Of(words); }));
    ResetStates(MatchRows<Unit>::Stride(rows.Size()));
    size_t first = 0;
    uint64_t above = 0;
    int64_t probe = bound < Core::Largest(rows.Size(), text.size())
                      ? kProbeColumns
                      : columns + 1;
    for (int64_t column = 0; column < columns;) {
      const int64_t to = std::min(column + at_once, columns);
      const auto top =
        static_cast<size_t>(std::max<int64_t>(0, column - high)) / kWordBits;
      const auto bottom =
        static_cast<size_t>(std::min(size, to - low) - 1) / kWordBits;
      for (; first < top; ++first) {
        above += CountBlock(first, kWordBits);
      }
      RunColumns(rows,
                 text.subspan(static_cast<size_t>(column),
                              static_cast<size_t>(to - column)),
                 first, bottom);
      column = to;
      if (column < probe) {
        continue;
      }
      probe = column + kProbeColumns;
      const int64_t row = column - shift;
      if (row <= static_cast<int64_t>(first * kWordBits)) {
        continue;
      }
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

  EditKernel(const DistanceBatch& batch, const uint64_t* limits, int64_t* out,
             const DistanceCheck<int64_t>& check) noexcept
    : _unit{batch.unit},
      _limits{limits},
      _out{out},
      _check{check},
      _pair{batch.context} {}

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

  static constexpr bool kFindsFewEdits = [] {
    if constexpr (Bounded<Core>) {
      return Core::kReplaces;
    }
    return false;
  }();

  bool AllowsFewEdits(std::string_view a, std::string_view b,
                      uint32_t at) const noexcept {
    return LimitAt(at) <= kFewEdits &&
           std::min(a.size(), b.size()) >= kLeastWaveBytes;
  }

  void FewEdits(std::string_view a, std::string_view b, size_t a_units,
                size_t b_units, uint32_t at) {
    _pair.Budget().Spend(b.size() / kWordChunks);
    const auto gap =
      static_cast<int64_t>(b_units) - static_cast<int64_t>(a_units);
    Store(at, CountFewEdits<true>(a, b, gap, static_cast<int64_t>(LimitAt(at)),
                                  [](size_t) { return false; }));
  }

  size_t HeadUnits(size_t shorter, uint32_t at) const noexcept {
    const uint64_t limit = LimitAt(at);
    if (_credit <= 0 || limit > (Bounded<Core> ? shorter / 8 : kFewEdits)) {
      return 0;
    }
    const size_t head = PairRun<Core>::HeadUnits(limit);
    return 8 * head <= shorter ? head : 0;
  }

  template<typename Unit>
  bool ExceedsLimit(std::span<const Unit> pattern, std::span<const Unit> text,
                    uint32_t at) {
    const uint64_t limit = LimitAt(at);
    if (limit > kFewEdits && !LookUnrelated(pattern, text)) {
      return false;
    }
    if (!_pair.Exceeds(pattern, text, limit)) {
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
    if (limit > kFewEdits && (is_short || limit >= longer / 4)) {
      return false;
    }
    return a.size() <= b.size() ? SettlesEarly(a, b, shared, at)
                                : SettlesEarly(b, a, shared, at);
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
  static constexpr int32_t kFirstCredit = 128;
  static constexpr int32_t kLengthCost = 1;
  static constexpr int32_t kHeadCost = 5;
  static constexpr int32_t kSettledGain = 16;

  template<typename Unit>
  IRS_NO_INLINE bool SettlesEarly(std::span<const Unit> pattern,
                                  std::span<const Unit> text, bool shared,
                                  uint32_t at) {
    const uint64_t limit = LimitAt(at);
    const bool few = limit <= kFewEdits;
    if constexpr (Bounded<Core>) {
      if (text.size() > kWordBits) {
        const bool cheap_lanes = shared && !few && text.size() <= 2 * kWordBits;
        if (cheap_lanes && !LookUnrelated(pattern, text)) {
          return false;
        }
        Store(at, _pair.RunUnits(pattern, text, limit));
        return true;
      }
    }
    return few && _credit > 0 && ExceedsLimit(pattern, text, at);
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
