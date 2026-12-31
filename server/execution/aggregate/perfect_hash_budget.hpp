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

#pragma once

#include <absl/algorithm/container.h>
#include <absl/numeric/bits.h>

#include <limits>
#include <optional>
#include <span>
#include <utility>

#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/aggregate_state.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

struct PerfectHashKey {
  Value least;
  idx_t bits;
  idx_t values;
};

struct PerfectHashBudget {
  using KeyTypes = IntegerTypes::With<bool>::BoolAsByte;

  static constexpr idx_t BYTES_PER_THREAD = idx_t(1) << 20;
  static constexpr idx_t MAX_BITS = 18;
  static constexpr idx_t DEFAULT_THRESHOLD_BITS = 12;

  static idx_t Bits(std::span<const PerfectHashKey> keys) {
    return absl::c_accumulate(
      keys, idx_t(0),
      [](idx_t bits, const PerfectHashKey& key) { return bits + key.bits; });
  }

  static optional_idx KeyBits(const hugeint_t& least,
                              const hugeint_t& greatest) {
    const auto span = greatest - least;
    if (span < 0 || span >= std::numeric_limits<int32_t>::max()) {
      return {};
    }
    return idx_t(absl::bit_width(span.lower + 1));
  }

  static std::optional<PerfectHashKey> KeyOf(
    const LogicalType& type, optional_ptr<const BaseStatistics> stats) {
    const auto physical_type = type.InternalType();
    if (!KeyTypes::Contains(physical_type)) {
      return {};
    }
    const bool has_bounds = stats && NumericStats::HasMinMax(*stats);
    if (!has_bounds && GetTypeIdSize(physical_type) > sizeof(int16_t)) {
      return {};
    }
    auto least =
      has_bounds ? NumericStats::Min(*stats) : Value::MinimumValue(type);
    const auto greatest =
      has_bounds ? NumericStats::Max(*stats) : Value::MaximumValue(type);
    const auto first = IntegralValue::Get(least);
    const auto last = IntegralValue::Get(greatest);
    const auto bits = KeyBits(first, last);
    if (!bits.IsValid()) {
      return {};
    }
    const bool can_be_null = !stats || stats->CanHaveNull();
    return PerfectHashKey{std::move(least), bits.GetIndex(),
                          (last - first).lower + 1 + can_be_null};
  }

  static idx_t StateBytes(
    std::span<const std::unique_ptr<Expression>> aggregates) {
    idx_t total = 0;
    for (auto& expr : aggregates) {
      auto& aggregate = downCast<BoundAggregateExpression>(*expr);
      auto& function = aggregate.Function();
      if (!function.HasStateSizeCallback()) {
        return std::numeric_limits<idx_t>::max();
      }
      AggregateStateInput state_input(function, aggregate.BindInfo().get());
      total += AlignValue(function.GetStateSizeCallback()(state_input));
    }
    return std::max<idx_t>(total, 1);
  }

  static idx_t MaxBits(
    ClientContext& context,
    std::span<const std::unique_ptr<Expression>> aggregates) {
    idx_t bits = Settings::Get<PerfectHtThresholdSetting>(context);
    if (bits < DEFAULT_THRESHOLD_BITS) {
      return bits;
    }
    const auto bytes = StateBytes(aggregates);
    if (bytes == std::numeric_limits<idx_t>::max()) {
      return bits;
    }
    while (bits < MAX_BITS &&
           (idx_t(1) << (bits + 1)) * bytes <= BYTES_PER_THREAD) {
      bits++;
    }
    return bits;
  }
};

}  // namespace duckdb
