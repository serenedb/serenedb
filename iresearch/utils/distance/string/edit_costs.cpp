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

#include <absl/numeric/int128.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <limits>
#include <span>
#include <string_view>
#include <type_traits>
#include <utility>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/distance/string/edit_kernels.hpp"
#include "iresearch/utils/distance/string/pattern_index.hpp"
#include "iresearch/utils/distance/string/scratch.hpp"
#include "iresearch/utils/distance/string/units.hpp"
#include "iresearch/utils/distance/string_distance.hpp"
#include "iresearch/utils/meta/dispatch.hpp"

namespace irs {
namespace string_distance {
namespace {

constexpr uint64_t kNoPath = std::numeric_limits<int64_t>::max();

constexpr uint64_t CostOf(int64_t cost) noexcept {
  return cost == kNotAllowed ? kNoPath : static_cast<uint64_t>(cost);
}

enum class SwapSums : uint8_t {
  None,
  Narrow,
  Wide,
};

struct LastSeen {
  uint64_t* before;
  size_t row;
};

template<typename Unit>
using Ids = UnitTable<Unit, uint32_t>;

template<typename Unit>
constexpr size_t TableWords(size_t columns) noexcept {
  return WordsFor<uint32_t>(Ids<Unit>::Values(columns)) +
         WordsFor<uint32_t>(columns);
}

constexpr size_t CellWords(size_t distinct, size_t columns) noexcept {
  return WordsFor<LastSeen>(distinct + 1) + (distinct + 3) * (columns + 1);
}

class GenericPair {
 public:
  GenericPair(const EditCosts& costs, duckdb::ClientContext* context) noexcept
    : _costs{costs},
      _fitting_units{
        (std::numeric_limits<uint64_t>::max() - kNoPath - CostOf(costs.swap)) /
        std::max(
          {CostOf(costs.insertion), CostOf(costs.deletion), uint64_t{1}})},
      _budget{context},
      _units{context, _inline_units},
      _table{context, _inline_table},
      _cells{context, _inline_cells} {}

  int64_t Run(TextUnit unit, std::string_view a, std::string_view b) {
    StripAffixes(unit, a, b);
    if (a.empty() || b.empty()) {
      const int64_t cost = a.empty() ? _costs.insertion : _costs.deletion;
      const auto units =
        static_cast<int64_t>(CountUnits(unit, a.empty() ? b : a));
      return units != 0 && cost == kNotAllowed ? kImpossible : units * cost;
    }
    return WithUnits(
      unit, a, b, _units, [](size_t, size_t) { return size_t{0}; },
      [&]<typename Unit>(std::span<const Unit> x, std::span<const Unit> y,
                         std::span<uint64_t>) {
        return Resolve(SumsOf(x.size() + y.size()), [&]<SwapSums kSums> {
          return y.size() <= x.size()
                   ? Fill<kSums>(x, y, CostOf(_costs.deletion),
                                 CostOf(_costs.insertion))
                   : Fill<kSums>(y, x, CostOf(_costs.insertion),
                                 CostOf(_costs.deletion));
        });
      });
  }

 private:
  SwapSums SumsOf(uint64_t units) const noexcept {
    if (_costs.swap == kNotAllowed) {
      return SwapSums::None;
    }
    return units <= _fitting_units ? SwapSums::Narrow : SwapSums::Wide;
  }

  template<SwapSums kSums, typename Unit>
  int64_t Fill(std::span<const Unit> rows, std::span<const Unit> columns,
               uint64_t row_cost, uint64_t column_cost) {
    using Sum =
      std::conditional_t<kSums == SwapSums::Wide, absl::uint128, uint64_t>;
    const uint64_t substitution = CostOf(_costs.substitution);
    const auto swap = static_cast<uint64_t>(_costs.swap);
    const size_t width = columns.size() + 1;
    uint64_t* const table =
      _table.Reserve(TableWords<Unit>(columns.size())).data();
    Ids<Unit> ids{reinterpret_cast<uint32_t*>(table)};
    auto* const column_ids = reinterpret_cast<uint32_t*>(
      table + WordsFor<uint32_t>(Ids<Unit>::Values(columns.size())));
    uint32_t distinct = 0;
    for (size_t column = 0; kSums != SwapSums::None && column < columns.size();
         ++column) {
      uint32_t& id = ids[columns[column]];
      distinct += id == 0;
      id = id == 0 ? distinct : id;
      column_ids[column] = id;
    }
    uint64_t* const memory =
      _cells.Reserve(CellWords(distinct, columns.size())).data();
    auto* const last_seen = reinterpret_cast<LastSeen*>(memory);
    uint64_t* cells = memory + WordsFor<LastSeen>(distinct + 1);
    for (size_t id = 0; id <= distinct; ++id, cells += width) {
      last_seen[id] = {.before = cells, .row = 0};
    }
    uint64_t* above = cells + width;
    above[0] = 0;
    for (size_t column = 1; column < width; ++column) {
      above[column] = std::min(above[column - 1] + column_cost, kNoPath);
    }
    for (size_t row = 1; row <= rows.size(); ++row) {
      const Unit unit = rows[row - 1];
      cells[0] = std::min(above[0] + row_cost, kNoPath);
      size_t matched = 0;
      for (size_t column = 1; column < width; ++column) {
        const bool equal = columns[column - 1] == unit;
        uint64_t cost = std::min(
          {above[column - 1] + (equal ? 0 : substitution),
           above[column] + row_cost, cells[column - 1] + column_cost, kNoPath});
        if constexpr (kSums != SwapSums::None) {
          const auto& seen = last_seen[column_ids[column - 1]];
          if (matched != 0 && seen.row != 0) {
            const auto swapped = Sum{seen.before[matched - 1]} + swap +
                                 Sum{row - seen.row - 1} * row_cost +
                                 Sum{column - matched - 1} * column_cost;
            cost = swapped < cost ? static_cast<uint64_t>(swapped) : cost;
          }
          matched = equal ? column : matched;
        }
        cells[column] = cost;
      }
      _budget.Spend(width);
      std::swap(above, cells);
      if constexpr (kSums != SwapSums::None) {
        auto& seen = last_seen[ids.Find(unit)];
        std::swap(seen.before, cells);
        seen.row = ids.Find(unit) == 0 ? 0 : row;
      }
    }
    const uint64_t distance = above[columns.size()];
    return distance == kNoPath ? kImpossible : static_cast<int64_t>(distance);
  }

  EditCosts _costs;
  uint64_t _fitting_units;
  InterruptBudget _budget;
  std::array<uint64_t, kInlineWords> _inline_units;
  std::array<uint64_t, TableWords<char16_t>(kWordBits)> _inline_table;
  std::array<uint64_t, CellWords(kWordBits, kWordBits)> _inline_cells;
  Scratch _units;
  Scratch _table;
  Scratch _cells;
};

enum class Algorithm : uint8_t {
  Kernel,
  Weighted,
  Hamming,
  Generic,
};

struct Plan {
  Algorithm algorithm = Algorithm::Generic;
  EditMetric metric = EditMetric::Levenshtein;
  WeightedCosts doubled;
  int64_t scale = 2;
  int64_t skew = 0;

  explicit Plan(const EditCosts& costs) noexcept
    : doubled{.gap = costs.insertion + costs.deletion,
              .substitution = 2 * std::min(costs.substitution,
                                           costs.insertion + costs.deletion)} {
    const auto [gap, substitution] = doubled;
    if (gap >= kNotAllowed) {
      if (gap == 2 * kNotAllowed && costs.substitution != kNotAllowed) {
        algorithm = Algorithm::Hamming;
        scale = substitution;
      }
      return;
    }
    const bool swaps = costs.swap < std::min(substitution, gap);
    if (swaps && (substitution != gap || 2 * costs.swap != gap)) {
      return;
    }
    skew = costs.insertion - costs.deletion;
    if (substitution != gap && substitution != 2 * gap) {
      algorithm = Algorithm::Weighted;
      scale = 1;
      return;
    }
    algorithm = Algorithm::Kernel;
    scale = gap;
    metric = swaps                 ? EditMetric::DamerauLevenshtein
             : substitution == gap ? EditMetric::Levenshtein
                                   : EditMetric::Lcs;
  }

  bool IsExact() const noexcept { return scale == 2 && skew == 0; }

  int64_t Total(int64_t distance, int64_t grown) const noexcept {
    const uint64_t doubled_total =
      static_cast<uint64_t>(scale) * static_cast<uint64_t>(distance) +
      static_cast<uint64_t>(skew) * static_cast<uint64_t>(grown);
    return distance == kImpossible ? distance
                                   : static_cast<int64_t>(doubled_total / 2);
  }
};

IRS_NO_INLINE int64_t GenericDistance(const EditCosts& costs, TextUnit unit,
                                      std::string_view a, std::string_view b) {
  return GenericPair{costs, nullptr}.Run(unit, a, b);
}

IRS_NO_INLINE void GenericDistances(const EditCosts& costs,
                                    const DistanceBatch& batch, int64_t* out) {
  GenericPair pair{costs, batch.context};
  for (size_t i = 0; i < batch.count; ++i) {
    const uint32_t at = batch.RowAt(i);
    out[at] = pair.Run(batch.unit, batch.a[at].AsView(), batch.b[at].AsView());
  }
}

int64_t Capped(int64_t distance, uint64_t limit) noexcept {
  return static_cast<uint64_t>(distance) > limit && distance != kImpossible
           ? static_cast<int64_t>(limit + 1)
           : distance;
}

IRS_NO_INLINE int64_t ConvertedDistance(const EditCosts& costs, TextUnit unit,
                                        std::string_view a, std::string_view b,
                                        uint64_t limit) {
  const Plan plan{costs};
  const int64_t distance = [&] {
    switch (plan.algorithm) {
      case Algorithm::Kernel:
        return KernelDistance(plan.metric, unit, a, b,
                              std::numeric_limits<uint64_t>::max());
      case Algorithm::Weighted:
        return WeightedDistance(plan.doubled, unit, a, b);
      case Algorithm::Hamming:
        return HammingDistance(unit, a, b);
      case Algorithm::Generic:
        return GenericDistance(costs, unit, a, b);
    }
  }();
  const int64_t grown = plan.skew == 0
                          ? 0
                          : static_cast<int64_t>(CountUnits(unit, b)) -
                              static_cast<int64_t>(CountUnits(unit, a));
  return Capped(plan.Total(distance, grown), limit);
}

}  // namespace
}  // namespace string_distance

using string_distance::Algorithm;

int64_t EditDistance(const EditCosts& costs, TextUnit unit, std::string_view a,
                     std::string_view b, uint64_t limit) {
  const string_distance::Plan plan{costs};
  return plan.algorithm == Algorithm::Kernel && plan.IsExact()
           ? string_distance::KernelDistance(plan.metric, unit, a, b, limit)
           : string_distance::ConvertedDistance(costs, unit, a, b, limit);
}

void EditDistances(const EditCosts& costs, const DistanceBatch& batch,
                   const uint64_t* limits, int64_t* out) {
  const string_distance::Plan plan{costs};
  switch (plan.algorithm) {
    case Algorithm::Kernel:
      string_distance::KernelDistances(plan.metric, batch,
                                       plan.IsExact() ? limits : nullptr, out);
      break;
    case Algorithm::Weighted:
      string_distance::WeightedDistances(plan.doubled, batch, out);
      break;
    case Algorithm::Hamming:
      string_distance::HammingDistances(batch, out);
      break;
    case Algorithm::Generic:
      string_distance::GenericDistances(costs, batch, out);
      break;
  }
  if (batch.count == 0 ||
      (plan.IsExact() && (!limits || plan.algorithm == Algorithm::Kernel))) {
    return;
  }
  const StringArgument a = batch.a;
  const StringArgument b = batch.b;
  const auto count_units = [&](const StringArgument& strings,
                               size_t at) IRS_FORCE_INLINE {
    return plan.skew == 0
             ? 0
             : static_cast<int64_t>(
                 string_distance::CountStoredUnits(batch.unit, strings[at]));
  };
  const size_t first = batch.RowAt(0);
  const int64_t a_shared = a.constant ? count_units(a, first) : 0;
  const int64_t b_shared = b.constant ? count_units(b, first) : 0;
  for (size_t i = 0; i < batch.count; ++i) {
    const uint32_t at = batch.RowAt(i);
    const int64_t a_units = a.constant ? a_shared : count_units(a, at);
    const int64_t b_units = b.constant ? b_shared : count_units(b, at);
    const int64_t distance = plan.Total(out[at], b_units - a_units);
    out[at] = limits ? string_distance::Capped(distance, limits[at]) : distance;
  }
}

const EditCosts* NamedCosts(const EditCosts& costs) noexcept {
  const string_distance::Plan plan{costs};
  if (!plan.IsExact()) {
    return nullptr;
  }
  if (plan.algorithm == Algorithm::Hamming) {
    return &kHamming;
  }
  if (plan.algorithm != Algorithm::Kernel) {
    return nullptr;
  }
  switch (plan.metric) {
    case string_distance::EditMetric::Levenshtein:
      return &kLevenshtein;
    case string_distance::EditMetric::DamerauLevenshtein:
      return &kDamerauLevenshtein;
    default:
      return &kLcs;
  }
}

void CheckEditDistances(const EditCosts& costs, const DistanceBatch& batch,
                        const DistanceCheck<int64_t>& check) {
  const string_distance::Plan plan{costs};
  SDB_ASSERT(plan.algorithm == Algorithm::Kernel && plan.IsExact());
  string_distance::CheckDistances(plan.metric, batch, check);
}

int64_t LargestEditDistance(const EditCosts& costs, size_t a,
                            size_t b) noexcept {
  const uint64_t shorter = std::min(a, b);
  const uint64_t longer = std::max(a, b);
  const int64_t pair =
    std::min(costs.substitution, costs.insertion + costs.deletion);
  const int64_t rest = a > b ? costs.deletion : costs.insertion;
  const uint64_t largest =
    (pair >= kNotAllowed ? 0 : shorter * static_cast<uint64_t>(pair)) +
    (rest >= kNotAllowed ? 0
                         : (longer - shorter) * static_cast<uint64_t>(rest));
  return static_cast<int64_t>(
    std::min<uint64_t>(largest, std::numeric_limits<int64_t>::max()));
}

int64_t AlignmentDistance(TextUnit unit, std::string_view a, std::string_view b,
                          uint64_t limit) {
  return string_distance::KernelDistance(string_distance::EditMetric::Alignment,
                                         unit, a, b, limit);
}

void AlignmentDistances(const DistanceBatch& batch, const uint64_t* limits,
                        int64_t* out) {
  string_distance::KernelDistances(string_distance::EditMetric::Alignment,
                                   batch, limits, out);
}

void CheckAlignmentDistances(const DistanceBatch& batch,
                             const DistanceCheck<int64_t>& check) {
  string_distance::CheckDistances(string_distance::EditMetric::Alignment, batch,
                                  check);
}

}  // namespace irs
