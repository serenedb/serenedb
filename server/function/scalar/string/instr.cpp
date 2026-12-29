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

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/string/string_common.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

struct InstrOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(const TA& haystack, const TB& needle) {
    const auto location = FindStrInStr(haystack, needle);
    return UnsafeNumericCast<TR>(
      location == DConstants::INVALID_INDEX
        ? 0U
        : Utf8CharacterCount(haystack.GetData(), location) + 1U);
  }
};

struct InstrAsciiOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(const TA& haystack, const TB& needle) {
    auto location = FindStrInStr(haystack, needle);
    return UnsafeNumericCast<TR>(
      location == DConstants::INVALID_INDEX ? 0U : location + 1U);
  }
};

static std::unique_ptr<BaseStatistics> InStrPropagateStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  auto& child_stats = input.child_stats;
  auto& expr = input.expr;
  D_ASSERT(child_stats.size() == 2);
  // can only propagate stats if the children have stats
  // for strpos, we only care if the FIRST string has unicode or not
  if (!StringStats::CanContainUnicode(child_stats[0])) {
    expr.FunctionMutable().SetFunctionCallback(
      ScalarFunction::BinaryFunction<string_t, string_t, int64_t,
                                     InstrAsciiOperator>);
  }
  return nullptr;
}

ScalarFunction InstrFun::GetFunction() {
  auto function = ScalarFunction(
    {}, LogicalType::BIGINT,
    ScalarFunction::BinaryFunction<string_t, string_t, int64_t, InstrOperator>,
    nullptr, InStrPropagateStats);
  function.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("search_string", LogicalType::VARCHAR);
  function.SetCollationHandling(
    FunctionCollationHandling::PUSH_COMBINABLE_COLLATIONS);
  return function;
}

}  // namespace duckdb
