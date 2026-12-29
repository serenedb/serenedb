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

#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/string.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/string/string_common.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

static bool SuffixFunction(const string_t& str, const string_t& suffix) {
  auto suffix_size = suffix.GetSize();
  auto str_size = str.GetSize();
  if (suffix_size > str_size) {
    return false;
  }

  return memcmp(str.GetData() + str_size - suffix_size, suffix.GetData(),
                suffix_size) == 0;
}

struct SuffixOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(const TA& left, const TB& right) {
    return SuffixFunction(left, right);
  }
};

FilterPropagateResult SuffixFilterPrune(
  const FunctionStatisticsPruneInput& input) {
  return PruneByPattern(
    input, [](const BaseStatistics& stats, const std::string& suffix) {
      if (LongerThanEveryText(stats, suffix.size())) {
        return FilterPropagateResult::FILTER_ALWAYS_FALSE;
      }
      if (StringStats::GetMinType(stats) != StringStatsType::EXACT_STATS ||
          StringStats::GetMaxType(stats) != StringStatsType::EXACT_STATS) {
        return FilterPropagateResult::NO_PRUNING_POSSIBLE;
      }
      const auto min = StringStats::Min(stats);
      if (min != StringStats::Max(stats)) {
        return FilterPropagateResult::NO_PRUNING_POSSIBLE;
      }
      return SuffixFunction(string_t(min), string_t(suffix))
               ? TrueUnlessNull(stats.CanHaveNull())
               : FilterPropagateResult::FILTER_ALWAYS_FALSE;
    });
}

}  // namespace

ScalarFunction SuffixFun::GetFunction() {
  ScalarFunction function(
    "suffix", {}, LogicalType::BOOLEAN,
    ScalarFunction::BinaryFunction<string_t, string_t, bool, SuffixOperator>);
  function.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("search_string", LogicalType::VARCHAR);
  function.SetCollationHandling(
    FunctionCollationHandling::PUSH_COMBINABLE_COLLATIONS);
  function.SetFilterPruneCallback(SuffixFilterPrune);
  return function;
}

}  // namespace duckdb
