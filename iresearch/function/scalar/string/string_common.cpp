////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/function/scalar/string_common.hpp"

#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/execution/expression_executor_state.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/storage/statistics/string_stats.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

void FillRepeated(ExpressionState& state, char* data, idx_t unit_size,
                  idx_t size) {
  static constexpr idx_t CHECK_BYTES = 1 << 20;
  if (unit_size == 1) {
    for (idx_t filled = 1; filled < size;) {
      auto chunk = std::min(CHECK_BYTES, size - filled);
      memset(data + filled, data[0], chunk);
      filled += chunk;
      if (filled < size) {
        state.InterruptCheck();
      }
    }
    return;
  }
  idx_t filled = std::min(unit_size, size);
  idx_t period = filled;
  while (filled < size) {
    auto chunk = std::min(period, size - filled);
    memcpy(data + filled, data, chunk);
    filled += chunk;
    if (period < CHECK_BYTES) {
      period = filled;
    } else {
      state.InterruptCheck();
    }
  }
}

FilterPropagateResult PrefixFilterPrune(
  const FunctionStatisticsPruneInput& input) {
  auto& children = input.function.GetChildren();

  // First check whether it's possible to prune completely.
  if (children.size() != 2 ||
      children[1]->GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }

  auto column_stats = input.ChildStats(0);
  if (!column_stats ||
      column_stats->GetStatsType() != StatisticsType::STRING_STATS) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  // If all rows are null, always false
  if (!column_stats->CanHaveNoNull()) {
    return FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }
  // If the constant is null, always false
  auto& constant = downCast<BoundConstantExpression>(*children[1]).GetValue();
  if (constant.IsNull()) {
    return FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }
  // Handle empty prefix
  auto prefix = StringValue::Get(constant);
  if (prefix.empty()) {
    return column_stats->CanHaveNull()
             ? FilterPropagateResult::FILTER_TRUE_OR_NULL
             : FilterPropagateResult::FILTER_ALWAYS_TRUE;
  }

  // Then check row group pruning with string stats min/max.
  if (StringStats::HasMaxStringLength(*column_stats) &&
      StringStats::MaxStringLength(*column_stats) < prefix.size()) {
    return FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }
  if (!StringStats::HasMinMax(*column_stats)) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }

  const auto min = StringStats::Min(*column_stats);
  const auto max = StringStats::Max(*column_stats);

  // prefix > max, always false
  if (StringStats::CompareStringStats(
        prefix, max, StringStats::GetMaxType(*column_stats)) > 0) {
    return FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }

  // next(prefix) <= min, always false
  auto upper_bound = prefix;
  if (StringUtil::FindNextPrefix(upper_bound)) {
    const auto min_compare = StringStats::CompareStringStats(
      upper_bound, min, StringStats::GetMinType(*column_stats));
    if (min_compare < 0) {
      return FilterPropagateResult::FILTER_ALWAYS_FALSE;
    }
    if (min_compare == 0 && StringStats::GetMinType(*column_stats) ==
                              StringStatsType::EXACT_STATS) {
      return FilterPropagateResult::FILTER_ALWAYS_FALSE;
    }
  }
  // Cases where min and max both start with the prefix.
  if (min.size() >= prefix.size() && max.size() >= prefix.size() &&
      memcmp(min.data(), prefix.c_str(), prefix.size()) == 0 &&
      memcmp(max.data(), prefix.c_str(), prefix.size()) == 0) {
    // NULL values produce NULL rather than true, so they prevent an always-true
    // result
    return column_stats->CanHaveNull()
             ? FilterPropagateResult::FILTER_TRUE_OR_NULL
             : FilterPropagateResult::FILTER_ALWAYS_TRUE;
  }
  return FilterPropagateResult::NO_PRUNING_POSSIBLE;
}

}  // namespace duckdb
