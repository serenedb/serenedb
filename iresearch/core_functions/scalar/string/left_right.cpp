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

#include <ctype.h>

#include <algorithm>
#include <limits>

#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/core_functions/scalar/string_functions.hpp"
#include "iresearch/function/scalar/string_common.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

struct LeftRightUnicode {
  template<typename TA, typename TR>
  static inline TR Operation(const TA& input) {
    return Length<TA, TR>(input);
  }

  static string_t Substring(Vector& result, const string_t& input,
                            int64_t offset, int64_t length) {
    return SubstringUnicode(result, input, offset, length);
  }
};

struct LeftRightGrapheme {
  template<typename TA, typename TR>
  static inline TR Operation(const TA& input) {
    return GraphemeCount<TA, TR>(input);
  }

  static string_t Substring(Vector& result, const string_t& input,
                            int64_t offset, int64_t length) {
    return SubstringGrapheme(result, input, offset, length);
  }
};

template<typename OP>
static string_t LeftScalarFunction(Vector& result, const string_t& str,
                                   int64_t pos) {
  if (pos >= 0) {
    return OP::Substring(result, str, 1, std::min<int64_t>(pos, str.GetSize()));
  }

  int64_t num_characters = OP::template Operation<string_t, int64_t>(str);
  pos = std::max<int64_t>(0, num_characters + pos);
  return OP::Substring(result, str, 1, pos);
}

template<typename OP>
static void LeftFunction(DataChunk& args, ExpressionState& state,
                         Vector& result) {
  const auto& str_vec = args.data[0];
  const auto& pos_vec = args.data[1];

  BinaryExecutor::Execute<string_t, int64_t, string_t>(
    str_vec, pos_vec, result, [&](const string_t& str, int64_t pos) {
      return LeftScalarFunction<OP>(result, str, pos);
    });
  StringVector::AddHeapReference(result, str_vec);
}

static std::unique_ptr<BaseStatistics> LeftPropagateStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  auto& children = input.expr.GetChildren();
  D_ASSERT(children.size() == 2);
  if (children[1]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
    return nullptr;
  }
  auto& length_value =
    downCast<BoundConstantExpression>(*children[1]).GetValue();
  if (length_value.IsNull()) {
    return nullptr;
  }
  auto length = length_value.GetValue<int64_t>();
  // a negative length counts from the back of each string, so no bounds can be
  // derived
  if (length < 0 || length > std::numeric_limits<uint32_t>::max()) {
    return nullptr;
  }
  return PropagateStringSliceStats(
    input, /*start_character_index=*/0,
    /*character_count=*/NumericCast<idx_t>(length));
}

static std::unique_ptr<FunctionData> LeftBind(BindScalarFunctionInput& input) {
  const auto count = input.TryGetConstant(1);
  if (count && !count->IsNull() &&
      count->GetValue<int64_t>() <= std::numeric_limits<uint32_t>::max()) {
    input.GetBoundFunction().SetErrorMode(FunctionErrors::CANNOT_ERROR);
  }
  return nullptr;
}

ScalarFunction LeftFun::GetFunction() {
  ScalarFunction function({}, LogicalType::VARCHAR,
                          LeftFunction<LeftRightUnicode>, LeftBind,
                          LeftPropagateStats);
  function.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("count", LogicalType::BIGINT);
  // throws if the resulting substring is out of the supported range
  function.SetFallible();
  return function;
}

ScalarFunction LeftGraphemeFun::GetFunction() {
  ScalarFunction function({}, LogicalType::VARCHAR,
                          LeftFunction<LeftRightGrapheme>);
  function.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("count", LogicalType::BIGINT);
  // throws if the resulting substring is out of the supported range
  function.SetFallible();
  return function;
}

template<typename OP>
static string_t RightScalarFunction(Vector& result, const string_t& str,
                                    int64_t pos) {
  int64_t num_characters = OP::template Operation<string_t, int64_t>(str);
  if (pos >= 0) {
    int64_t len = std::min<int64_t>(num_characters, pos);
    int64_t start = num_characters - len + 1;
    return OP::Substring(result, str, start, len);
  }

  int64_t len = 0;
  if (pos != std::numeric_limits<int64_t>::min()) {
    len = num_characters - std::min<int64_t>(num_characters, -pos);
  }
  int64_t start = num_characters - len + 1;
  return OP::Substring(result, str, start, len);
}

template<typename OP>
static void RightFunction(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  const auto& str_vec = args.data[0];
  const auto& pos_vec = args.data[1];
  BinaryExecutor::Execute<string_t, int64_t, string_t>(
    str_vec, pos_vec, result, [&](const string_t& str, int64_t pos) {
      return RightScalarFunction<OP>(result, str, pos);
    });
  StringVector::AddHeapReference(result, str_vec);
}

ScalarFunction RightFun::GetFunction() {
  ScalarFunction function({}, LogicalType::VARCHAR,
                          RightFunction<LeftRightUnicode>);
  function.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("count", LogicalType::BIGINT);
  return function;
}

ScalarFunction RightGraphemeFun::GetFunction() {
  ScalarFunction function({}, LogicalType::VARCHAR,
                          RightFunction<LeftRightGrapheme>);
  function.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("count", LogicalType::BIGINT);
  // throws if the resulting substring is out of the supported range
  function.SetFallible();
  return function;
}

}  // namespace duckdb
