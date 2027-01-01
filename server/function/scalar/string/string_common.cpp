////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/function/scalar/string/string_common.hpp"

#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/string.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/execution/expression/state.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

idx_t WithBackslashEscape(std::string_view pattern, std::string_view escape,
                          char* result) {
  auto* out = result;
  for (size_t i = 0; i < pattern.size(); i++) {
    if (!escape.empty() && pattern[i] == escape.front() &&
        pattern.substr(i).starts_with(escape)) {
      *out++ = '\\';
      i += escape.size();
      if (i < pattern.size()) {
        *out++ = pattern[i];
      }
      continue;
    }
    if (pattern[i] == '\\') {
      *out++ = '\\';
    }
    *out++ = pattern[i];
  }
  return out - result;
}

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
  return PruneByPattern(
    input, [](const BaseStatistics& stats, const std::string& prefix) {
      if (prefix.empty()) {
        return TrueUnlessNull(stats.CanHaveNull());
      }
      if (LongerThanEveryText(stats, prefix.size())) {
        return FilterPropagateResult::FILTER_ALWAYS_FALSE;
      }
      if (!StringStats::HasMinMax(stats)) {
        return FilterPropagateResult::NO_PRUNING_POSSIBLE;
      }

      const auto min = StringStats::Min(stats);
      const auto max = StringStats::Max(stats);

      // prefix > max, always false
      if (StringStats::CompareStringStats(prefix, max,
                                          StringStats::GetMaxType(stats)) > 0) {
        return FilterPropagateResult::FILTER_ALWAYS_FALSE;
      }

      // next(prefix) <= min, always false
      auto upper_bound = prefix;
      if (StringUtil::FindNextPrefix(upper_bound)) {
        const auto min_compare = StringStats::CompareStringStats(
          upper_bound, min, StringStats::GetMinType(stats));
        if (min_compare < 0 ||
            (min_compare == 0 &&
             StringStats::GetMinType(stats) == StringStatsType::EXACT_STATS)) {
          return FilterPropagateResult::FILTER_ALWAYS_FALSE;
        }
      }
      return min.starts_with(prefix) && max.starts_with(prefix)
               ? TrueUnlessNull(stats.CanHaveNull())
               : FilterPropagateResult::NO_PRUNING_POSSIBLE;
    });
}

}  // namespace duckdb
