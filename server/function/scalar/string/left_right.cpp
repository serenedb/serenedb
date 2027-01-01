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

#include <ctype.h>

#include <algorithm>
#include <limits>

#include "iresearch/types/statistics/base.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/string/string_common.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

template<auto COUNT, auto SUBSTRING>
static void LeftFunction(DataChunk& args, ExpressionState& state,
                         Vector& result) {
  BinaryExecutor::Execute<string_t, int64_t, string_t>(
    args.data[0], args.data[1], result, [&](const string_t& str, int64_t pos) {
      return SUBSTRING(result, str, 1,
                       pos >= 0 ? std::min<int64_t>(pos, str.GetSize())
                                : std::max<int64_t>(0, COUNT(str) + pos));
    });
  StringVector::AddHeapReference(result, args.data[0]);
}

template<auto COUNT, auto SUBSTRING>
static void RightFunction(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  BinaryExecutor::Execute<string_t, int64_t, string_t>(
    args.data[0], args.data[1], result, [&](const string_t& str, int64_t pos) {
      const int64_t num_characters = COUNT(str);
      int64_t len = 0;
      if (pos >= 0) {
        len = std::min(num_characters, pos);
      } else if (pos != std::numeric_limits<int64_t>::min()) {
        len = num_characters - std::min(num_characters, -pos);
      }
      return SUBSTRING(result, str, num_characters - len + 1, len);
    });
  StringVector::AddHeapReference(result, args.data[0]);
}

static std::unique_ptr<BaseStatistics> LeftPropagateStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  auto& children = input.expr.GetChildren();
  D_ASSERT(children.size() == 2);
  const auto length = BoundConstantExpression::TryGetInt64(*children[1]);
  // a negative length counts from the back of each string, so no bounds can be
  // derived
  if (!length || *length < 0 ||
      *length > std::numeric_limits<uint32_t>::max()) {
    return nullptr;
  }
  return PropagateStringSliceStats(
    input, /*start_character_index=*/0,
    /*character_count=*/NumericCast<idx_t>(*length));
}

static std::unique_ptr<FunctionData> LeftBind(BindScalarFunctionInput& input) {
  const auto count = input.TryGetConstant(1);
  if (count && !count->IsNull() &&
      count->GetValue<int64_t>() <= std::numeric_limits<uint32_t>::max()) {
    input.GetBoundFunction().SetErrorMode(FunctionErrors::CANNOT_ERROR);
  }
  return nullptr;
}

static ScalarFunction CountedFunction(
  scalar_function_t function, bind_scalar_function_t bind = nullptr,
  function_statistics_t statistics = nullptr) {
  ScalarFunction result(
    {{"string", LogicalType::VARCHAR}, {"count", LogicalType::BIGINT}},
    LogicalType::VARCHAR, std::move(function), bind, statistics);
  // throws if the resulting substring is out of the supported range
  result.SetFallible();
  return result;
}

ScalarFunction LeftFun::GetFunction() {
  return CountedFunction(
    LeftFunction<Length<string_t, int64_t>, SubstringUnicode>, LeftBind,
    LeftPropagateStats);
}

ScalarFunction LeftGraphemeFun::GetFunction() {
  return CountedFunction(
    LeftFunction<GraphemeCount<string_t, int64_t>, SubstringGrapheme>);
}

ScalarFunction RightFun::GetFunction() {
  auto function =
    CountedFunction(RightFunction<Length<string_t, int64_t>, SubstringUnicode>);
  function.SetErrorMode(FunctionErrors::CANNOT_ERROR);
  return function;
}

ScalarFunction RightGraphemeFun::GetFunction() {
  return CountedFunction(
    RightFunction<GraphemeCount<string_t, int64_t>, SubstringGrapheme>);
}

}  // namespace duckdb
