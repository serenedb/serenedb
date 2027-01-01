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
#include <cstdint>
#include <limits>
#include <span>
#include <string_view>
#include <utility>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/distance/string/edit_kernels.hpp"
#include "iresearch/utils/distance/string/lanes.hpp"
#include "iresearch/utils/distance/string/scratch.hpp"
#include "iresearch/utils/distance/string/units.hpp"
#include "iresearch/utils/distance/string_distance.hpp"
#include "iresearch/utils/meta/dispatch.hpp"

#pragma clang diagnostic ignored "-Wpsabi"

namespace irs::string_distance {
namespace {

using Cell = uint16_t;
using Cells = LaneWords<Cell>;

constexpr int64_t kMostLaneCost =
  std::numeric_limits<Cell>::max() / (2 * kWordBits + 1);

inline std::array<uint8_t, kLanes> PositionsOfLanes() noexcept {
  const std::array<Bytes, sizeof(Cell)> lanes{simd::Iota<Bytes>(), Bytes{}};
  const auto order =
    std::bit_cast<std::array<Cell, kLanes>>(Widen<Cell>(lanes.data()));
  std::array<uint8_t, kLanes> positions;
  for (size_t i = 0; i < kLanes; ++i) {
    positions[order[i]] = static_cast<uint8_t>(i);
  }
  return positions;
}

template<Isa kIsa>
IRS_FORCE_INLINE void FillLanes(const LanePatterns& pattern, LaneGroup& group,
                                const WeightedCosts& costs, Cell* distances,
                                InterruptBudget& budget) {
  using V = LaneVec<Cell>;
  std::array<Cells, kWordBits + 1> cells;
  const auto gap = static_cast<Cell>(costs.gap);
  const auto substitution = static_cast<Cell>(costs.substitution);
  const size_t rows = group.longest_pattern;
  for (size_t row = 0; row <= rows; ++row) {
    cells[row].fill(V{} + static_cast<Cell>(row * gap));
  }
  for (size_t lane = 0; lane < kLanes; ++lane) {
    distances[lane] = static_cast<Cell>(group.pattern_size[lane] * gap);
  }
  const auto positions = PositionsOfLanes();
  const auto* values = reinterpret_cast<const Cell*>(cells.data());
  const Bytes text_sizes = Remaining(group.text_size, 0, uint32_t{kWordBits});
  size_t column = 0;
  ForEachUnit<kIsa>(
    group, rows, budget,
    [&]<bool kAll>(const Bytes* unit, const Bytes&) IRS_FORCE_INLINE {
      Cells diagonal = cells[0];
      Cells above;
      for (size_t part = 0; part < above.size(); ++part) {
        above[part] = diagonal[part] + gap;
      }
      cells[0] = above;
      const Bytes* pattern_unit = pattern.units;
      for (size_t row = 1; row <= rows; ++row, pattern_unit += pattern.planes) {
        Bytes different = unit[0] ^ pattern_unit[0];
        if (pattern.planes == kMaxPlanes) {
          different |= unit[1] ^ pattern_unit[1];
        }
        std::array<Bytes, sizeof(Cell)> same;
        same.fill(std::bit_cast<Bytes>(different == 0));
        const auto equal = Widen<Cell>(same.data());
        for (size_t part = 0; part < above.size(); ++part) {
          const V left = cells[row][part];
          const V replaced =
            diagonal[part] + AndNot(equal[part], V{} + substitution);
          const V shifted = __builtin_elementwise_min(left, above[part]) + gap;
          above[part] = __builtin_elementwise_min(replaced, shifted);
          diagonal[part] = left;
          cells[row][part] = above[part];
        }
      }
      ++column;
      for (uint64_t ended =
             simd::MoveMask(text_sizes == static_cast<uint8_t>(column));
           ended != 0; ended &= ended - 1) {
        const auto lane = static_cast<size_t>(std::countr_zero(ended));
        distances[lane] =
          values[group.pattern_size[lane] * kLanes + positions[lane]];
      }
    });
}

class WeightedPair {
 public:
  WeightedPair(const WeightedCosts& costs,
               duckdb::ClientContext* context) noexcept
    : _costs{costs},
      _narrow_units{static_cast<size_t>(
        std::numeric_limits<int32_t>::max() /
        std::max({costs.gap, costs.substitution, int64_t{1}}))},
      _budget{context},
      _units{context, _inline},
      _cells{context, {}} {}

  InterruptBudget& Budget() noexcept { return _budget; }

  int64_t Run(TextUnit unit, std::string_view a, std::string_view b) {
    StripAffixes(unit, a, b);
    return WithUnits(
      unit, a, b, _units,
      [](size_t x, size_t y) {
        return CellWords<int64_t, char32_t>(std::min(x, y), std::max(x, y));
      },
      [&]<typename Unit>(std::span<const Unit> x, std::span<const Unit> y,
                         std::span<uint64_t> spare) {
        return x.size() <= y.size() ? RunUnits(x, y, spare)
                                    : RunUnits(y, x, spare);
      });
  }

 private:
  template<typename Value, typename Unit>
  static size_t CellWords(size_t shorter, size_t longer) noexcept {
    return WordsFor<Value>(3 * (shorter + 1)) + WordsFor<Unit>(longer);
  }

  template<typename Unit>
  int64_t RunUnits(std::span<const Unit> shorter, std::span<const Unit> longer,
                   std::span<uint64_t> spare) {
    return shorter.size() + longer.size() <= _narrow_units
             ? RunDiagonals<int32_t>(shorter, longer, spare)
             : RunDiagonals<uint64_t>(shorter, longer, spare);
  }

  template<typename Value, typename Unit>
  int64_t RunDiagonals(std::span<const Unit> shorter,
                       std::span<const Unit> longer,
                       std::span<uint64_t> spare) {
    const size_t rows = shorter.size();
    const size_t columns = longer.size();
    const auto gap = static_cast<Value>(_costs.gap);
    const auto substitution = static_cast<Value>(_costs.substitution);
    const size_t words = CellWords<Value, Unit>(rows, columns);
    uint64_t* const memory =
      (words <= spare.size() ? spare : _cells.Reserve(words)).data();
    auto* const reversed =
      reinterpret_cast<Unit*>(memory + WordsFor<Value>(3 * (rows + 1)));
    absl::c_reverse_copy(longer, reversed);
    auto* current = reinterpret_cast<Value*>(memory);
    Value* previous = current + rows + 1;
    Value* older = previous + rows + 1;
    current[0] = 0;
    for (size_t diagonal = 1; diagonal <= rows + columns; ++diagonal) {
      std::swap(older, previous);
      std::swap(previous, current);
      const size_t from = std::max(diagonal, columns) - columns;
      const size_t to = std::min(rows, diagonal);
      const auto edge = static_cast<Value>(static_cast<Value>(diagonal) * gap);
      if (from == 0) {
        current[0] = edge;
      }
      if (to == diagonal) {
        current[to] = edge;
      }
      const size_t first = std::max<size_t>(from, 1);
      Step(current, previous, older, shorter.data(),
           reversed + columns - diagonal + first, first,
           std::min(to, diagonal - 1), gap, substitution);
      _budget.Spend((to - from) / kWordChunks + 1);
    }
    return static_cast<int64_t>(current[rows]);
  }

  template<typename Value, typename Unit>
  static void Step(Value* IRS_RESTRICT current,
                   const Value* IRS_RESTRICT previous,
                   const Value* IRS_RESTRICT older,
                   const Unit* IRS_RESTRICT shorter,
                   const Unit* IRS_RESTRICT longer, size_t from, size_t to,
                   Value gap, Value substitution) noexcept {
    for (size_t i = from; i <= to; ++i) {
      const Value replaced =
        older[i - 1] + (shorter[i - 1] == longer[i - from] ? 0 : substitution);
      const Value shifted = std::min(previous[i - 1], previous[i]) + gap;
      current[i] = std::min(replaced, shifted);
    }
  }

  WeightedCosts _costs;
  size_t _narrow_units;
  InterruptBudget _budget;
  std::array<uint64_t, kInlineWords> _inline;
  Scratch _units;
  Scratch _cells;
};

class WeightedKernel {
 public:
  static constexpr bool kStripsAffixes = true;
  static constexpr bool kHasLimits = false;
  static constexpr bool kFindsEqual = true;
  static constexpr bool kSharesPattern = false;
  static constexpr size_t kMaxUnits = kWordBits;

  WeightedKernel(TextUnit unit, const WeightedCosts& costs, int64_t* out,
                 duckdb::ClientContext* context)
    : _unit{unit}, _costs{costs}, _out{out}, _pair{costs, context} {}

  void OneEmpty(uint32_t at, size_t units) noexcept {
    _out[at] = static_cast<int64_t>(units) * _costs.gap;
  }

  void BothEqual(uint32_t at) noexcept { _out[at] = 0; }

  void Pair(std::string_view a, std::string_view b, uint32_t at) {
    _out[at] = _pair.Run(_unit, a, b);
  }

  void Group(const LanePatterns& pattern, LaneGroup& group) {
    std::array<Cell, kLanes> distances;
    Resolve<IsaAxis>(HasAvx512(), [&]<Isa kIsa> {
      Compiled<kIsa, FillLanes<kIsa>>::Run(pattern, group, _costs,
                                           distances.data(), _pair.Budget());
    });
    for (size_t lane = 0; lane < group.count; ++lane) {
      _out[group.at[lane]] = distances[lane];
    }
  }

 private:
  TextUnit _unit;
  WeightedCosts _costs;
  int64_t* _out;
  WeightedPair _pair;
};

}  // namespace

int64_t WeightedDistance(const WeightedCosts& costs, TextUnit unit,
                         std::string_view a, std::string_view b) {
  return WeightedPair{costs, nullptr}.Run(unit, a, b);
}

void WeightedDistances(const WeightedCosts& costs, const DistanceBatch& batch,
                       int64_t* out) {
  if (std::max(costs.gap, costs.substitution) <= kMostLaneCost) {
    WeightedKernel kernel{batch.unit, costs, out, batch.context};
    RunLanes(kernel, batch);
    return;
  }
  WeightedPair pair{costs, batch.context};
  for (size_t i = 0; i < batch.count; ++i) {
    const uint32_t at = batch.RowAt(i);
    out[at] = pair.Run(batch.unit, batch.a[at].AsView(), batch.b[at].AsView());
  }
}

}  // namespace irs::string_distance
