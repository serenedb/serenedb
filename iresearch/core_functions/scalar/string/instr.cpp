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

#include "iresearch/common/exception.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/core_functions/scalar/string_functions.hpp"
#include "iresearch/function/scalar/string_common.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"

namespace duckdb {

struct InstrOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(const TA& haystack, const TB& needle) {
    int64_t string_position = 0;

    auto location = FindStrInStr(haystack, needle);
    if (location != DConstants::INVALID_INDEX) {
      auto str = haystack.GetData();
      D_ASSERT(location <= haystack.GetSize());
      for (idx_t pos = 0; pos < location; ++string_position) {
        int32_t codepoint;
        pos += DecodeCodepoint(str + pos, location - pos, codepoint);
      }
      ++string_position;
    }
    return string_position;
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
