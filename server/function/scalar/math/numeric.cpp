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

#include <absl/functional/overload.h>

#include <array>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <numbers>
#include <numeric>
#include <string_view>
#include <type_traits>
#include <utility>

#include "iresearch/types/bit.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/operator/abs.hpp"
#include "iresearch/types/operator/decimal_cast.hpp"
#include "iresearch/types/operator/greatest_common_divisor.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/types/text/number.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/cpu_features.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/math/functions.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

template<typename ERROR_OP, typename IEEE_OP>
static std::unique_ptr<FunctionData> BindIEEEFloatingUnary(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  if (Settings::Get<IeeeFloatingPointOpsSetting>(input.GetClientContext())) {
    bound_function.SetFunctionCallback(
      ScalarFunction::UnaryFunction<double, double, IEEE_OP>);
  } else {
    bound_function.SetFunctionCallback(
      ScalarFunction::UnaryFunction<double, double, ERROR_OP>);
  }
  return nullptr;
}

template<typename ERROR_OP, typename IEEE_OP>
static std::unique_ptr<FunctionData> BindIEEEFloatingBinary(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  if (Settings::Get<IeeeFloatingPointOpsSetting>(input.GetClientContext())) {
    bound_function.SetFunctionCallback(
      ScalarFunction::BinaryFunction<double, double, double, IEEE_OP>);
  } else {
    bound_function.SetFunctionCallback(
      ScalarFunction::BinaryFunction<double, double, double, ERROR_OP>);
  }
  return nullptr;
}

// Names the unary argument "x", shared by most math functions/operators in this
// file.
static ScalarFunction NameXArgument(ScalarFunction fun,
                                    const LogicalType& type) {
  fun.GetSignature().AddParameter("x", type);
  return fun;
}

// Names the "x,precision" pair shared by round/round_even/trunc's binary
// overloads.
static ScalarFunction NameXPrecisionArguments(ScalarFunction fun,
                                              const LogicalType& type) {
  fun.GetSignature().AddParameter("x", type).AddParameter("precision",
                                                          LogicalType::INTEGER);
  return fun;
}

template<typename TR, typename OP>
static scalar_function_t GetScalarIntegerUnaryFunctionFixedReturn(
  const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::TINYINT:
      return &ScalarFunction::UnaryFunction<int8_t, TR, OP>;
    case LogicalTypeId::SMALLINT:
      return &ScalarFunction::UnaryFunction<int16_t, TR, OP>;
    case LogicalTypeId::INTEGER:
      return &ScalarFunction::UnaryFunction<int32_t, TR, OP>;
    case LogicalTypeId::BIGINT:
      return &ScalarFunction::UnaryFunction<int64_t, TR, OP>;
    case LogicalTypeId::HUGEINT:
      return &ScalarFunction::UnaryFunction<hugeint_t, TR, OP>;
    default:
      throw NotImplementedException(
        "Unimplemented type for GetScalarIntegerUnaryFunctionFixedReturn");
  }
}

//===--------------------------------------------------------------------===//
// nextafter
//===--------------------------------------------------------------------===//

namespace {

struct NextAfterOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA base, TB exponent) {
    throw NotImplementedException("Unimplemented type for NextAfter Function");
  }

  template<typename TA, typename TB, typename TR>
  static inline double Operation(double input, double approximate_to) {
    return nextafter(input, approximate_to);
  }
  template<typename TA, typename TB, typename TR>
  static inline float Operation(float input, float approximate_to) {
    return nextafterf(input, approximate_to);
  }
};

}  // namespace

ScalarFunctionSet NextAfterFun::GetFunctions() {
  ScalarFunctionSet next_after_fun;
  ScalarFunction double_fun(
    {}, LogicalType::DOUBLE,
    ScalarFunction::BinaryFunction<double, double, double, NextAfterOperator>);
  double_fun.GetSignature()
    .AddParameter("x", LogicalType::DOUBLE)
    .AddParameter("y", LogicalType::DOUBLE);
  next_after_fun.AddFunction(double_fun);
  ScalarFunction float_fun(
    {}, LogicalType::FLOAT,
    ScalarFunction::BinaryFunction<float, float, float, NextAfterOperator>);
  float_fun.GetSignature()
    .AddParameter("x", LogicalType::FLOAT)
    .AddParameter("y", LogicalType::FLOAT);
  next_after_fun.AddFunction(float_fun);
  return next_after_fun;
}

//===--------------------------------------------------------------------===//
// abs
//===--------------------------------------------------------------------===//
template<typename T>
static std::unique_ptr<BaseStatistics> PropagateAbsStats(
  FunctionStatisticsInput& input) {
  auto& lstats = input.child_stats[0];
  auto& expr = input.expr;
  auto stats = NumericStats::CreateUnknown(expr.GetReturnType());
  stats.CopyValidity(lstats);
  if (!NumericStats::HasMinMax(lstats)) {
    return stats.ToUnique();
  }
  const auto min = NumericStats::GetMinUnsafe<T>(lstats);
  const auto max = NumericStats::GetMaxUnsafe<T>(lstats);
  bool changes_values;
  if constexpr (std::is_floating_point_v<T>) {
    if (Value::IsNan(min) || Value::IsNan(max)) {
      return nullptr;
    }
    // a zero bound can stand for -0.0, whose sign abs clears
    changes_values = min <= 0;
  } else {
    if (min == NumericLimits<T>::Minimum()) {
      return stats.ToUnique();
    }
    changes_values = min < 0;
  }
  if (!changes_values) {
    *input.expr_ptr = std::move(input.expr.GetChildrenMutable()[0]);
    return lstats.ToUnique();
  }
  if (max <= 0) {
    NumericStats::SetMin(stats, AbsOperator::Operation<T, T>(max));
    NumericStats::SetMax(stats, AbsOperator::Operation<T, T>(min));
  } else {
    NumericStats::SetMin(stats, T(0));
    NumericStats::SetMax(stats,
                         std::max(max, AbsOperator::Operation<T, T>(min)));
  }
  expr.FunctionMutable().SetFunctionCallback(
    ScalarFunction::GetScalarUnaryFunction<AbsOperator>(expr.GetReturnType()));
  return stats.ToUnique();
}

static std::unique_ptr<BaseStatistics> PropagateAbsStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  D_ASSERT(input.child_stats.size() == 1);
  switch (input.expr.GetReturnType().InternalType()) {
    case PhysicalType::INT8:
      return PropagateAbsStats<int8_t>(input);
    case PhysicalType::INT16:
      return PropagateAbsStats<int16_t>(input);
    case PhysicalType::INT32:
      return PropagateAbsStats<int32_t>(input);
    case PhysicalType::INT64:
      return PropagateAbsStats<int64_t>(input);
    case PhysicalType::INT128:
      return PropagateAbsStats<hugeint_t>(input);
    case PhysicalType::FLOAT:
      return PropagateAbsStats<float>(input);
    case PhysicalType::DOUBLE:
      return PropagateAbsStats<double>(input);
    default:
      throw InternalException("abs statistics for an unsupported type");
  }
}

template<typename OP>
static std::unique_ptr<FunctionData> DecimalUnaryOpBind(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  auto decimal_type = arguments[0]->GetReturnType();
  switch (decimal_type.InternalType()) {
    case PhysicalType::INT16:
      bound_function.SetFunctionCallback(
        ScalarFunction::GetScalarUnaryFunction<OP>(LogicalTypeId::SMALLINT));
      break;
    case PhysicalType::INT32:
      bound_function.SetFunctionCallback(
        ScalarFunction::GetScalarUnaryFunction<OP>(LogicalTypeId::INTEGER));
      break;
    case PhysicalType::INT64:
      bound_function.SetFunctionCallback(
        ScalarFunction::GetScalarUnaryFunction<OP>(LogicalTypeId::BIGINT));
      break;
    default:
      bound_function.SetFunctionCallback(
        ScalarFunction::GetScalarUnaryFunction<OP>(LogicalTypeId::HUGEINT));
      break;
  }
  bound_function.GetArguments()[0] = decimal_type;
  bound_function.SetReturnType(decimal_type);
  return nullptr;
}

ScalarFunctionSet AbsOperatorFun::GetFunctions() {
  ScalarFunctionSet abs;
  for (auto& type : LogicalType::Numeric()) {
    switch (type.id()) {
      case LogicalTypeId::DECIMAL:
        abs.AddFunction(NameXArgument(
          ScalarFunction({}, type, nullptr, DecimalUnaryOpBind<AbsOperator>),
          type));
        break;
      case LogicalTypeId::TINYINT:
      case LogicalTypeId::SMALLINT:
      case LogicalTypeId::INTEGER:
      case LogicalTypeId::BIGINT:
      case LogicalTypeId::HUGEINT: {
        auto function = NameXArgument(
          ScalarFunction(
            {}, type,
            ScalarFunction::GetScalarUnaryFunction<TryAbsOperator>(type)),
          type);
        function.SetStatisticsCallback(PropagateAbsStats);
        abs.AddFunction(function);
        break;
      }
      case LogicalTypeId::FLOAT:
      case LogicalTypeId::DOUBLE: {
        auto function = NameXArgument(
          ScalarFunction(
            {}, type,
            ScalarFunction::GetScalarUnaryFunction<AbsOperator>(type)),
          type);
        function.SetStatisticsCallback(PropagateAbsStats);
        abs.AddFunction(function);
        break;
      }
      case LogicalTypeId::UTINYINT:
      case LogicalTypeId::USMALLINT:
      case LogicalTypeId::UINTEGER:
      case LogicalTypeId::UBIGINT:
        abs.AddFunction(NameXArgument(
          ScalarFunction({}, type, ScalarFunction::NopFunction), type));
        break;
      default:
        abs.AddFunction(NameXArgument(
          ScalarFunction(
            {}, type,
            ScalarFunction::GetScalarUnaryFunction<AbsOperator>(type)),
          type));
        break;
    }
  }
  abs.SetFallible();
  return abs;
}

//===--------------------------------------------------------------------===//
// bit_count
//===--------------------------------------------------------------------===//

namespace {

struct BitCntOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    using TU = typename std::make_unsigned<TA>::type;
    TR count = 0;
    for (auto value = TU(input); value; ++count) {
      value &= (value - 1);
    }
    return count;
  }
};

struct HugeIntBitCntOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    using TU = typename std::make_unsigned<int64_t>::type;
    TR count = 0;

    for (auto value = TU(input.upper); value; ++count) {
      value &= (value - 1);
    }
    for (auto value = TU(input.lower); value; ++count) {
      value &= (value - 1);
    }
    return count;
  }
};

struct BitStringBitCntOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    TR count = Bit::BitCount(input);
    return UnsafeNumericCast<TR>(count);
  }
};

}  // namespace
ScalarFunctionSet BitCountFun::GetFunctions() {
  ScalarFunctionSet functions;
  functions.AddFunction(NameXArgument(
    ScalarFunction(
      {}, LogicalType::TINYINT,
      ScalarFunction::UnaryFunction<int8_t, int8_t, BitCntOperator>),
    LogicalType::TINYINT));
  functions.AddFunction(NameXArgument(
    ScalarFunction(
      {}, LogicalType::TINYINT,
      ScalarFunction::UnaryFunction<int16_t, int8_t, BitCntOperator>),
    LogicalType::SMALLINT));
  functions.AddFunction(NameXArgument(
    ScalarFunction(
      {}, LogicalType::TINYINT,
      ScalarFunction::UnaryFunction<int32_t, int8_t, BitCntOperator>),
    LogicalType::INTEGER));
  functions.AddFunction(NameXArgument(
    ScalarFunction(
      {}, LogicalType::TINYINT,
      ScalarFunction::UnaryFunction<int64_t, int8_t, BitCntOperator>),
    LogicalType::BIGINT));
  functions.AddFunction(NameXArgument(
    ScalarFunction(
      {}, LogicalType::SMALLINT,
      ScalarFunction::UnaryFunction<hugeint_t, int16_t, HugeIntBitCntOperator>),
    LogicalType::HUGEINT));
  functions.AddFunction(NameXArgument(
    ScalarFunction({}, LogicalType::BIGINT,
                   ScalarFunction::UnaryFunction<string_t, int64_t,
                                                 BitStringBitCntOperator>),
    LogicalType::BIT));
  return functions;
}

//===--------------------------------------------------------------------===//
// sign
//===--------------------------------------------------------------------===//
namespace {

struct SignOperator {
  template<typename TA, typename TR>
  static TR Operation(TA input) {
    if (input == TA(0)) {
      return 0;
    } else if (input > TA(0)) {
      return 1;
    } else {
      return -1;
    }
  }
};

template<>
int8_t SignOperator::Operation(float input) {
  if (input == 0 || Value::IsNan(input)) {
    return 0;
  } else if (input > 0) {
    return 1;
  } else {
    return -1;
  }
}

template<>
int8_t SignOperator::Operation(double input) {
  if (input == 0 || Value::IsNan(input)) {
    return 0;
  } else if (input > 0) {
    return 1;
  } else {
    return -1;
  }
}

// Returns whether we could safely produce output bounds.
template<typename T>
bool SignStatsBounds(const BaseStatistics& input_stats, int8_t& min_sign,
                     int8_t& max_sign) {
  auto min = NumericStats::GetMin<T>(input_stats);
  auto max = NumericStats::GetMax<T>(input_stats);
  if constexpr (std::is_floating_point<T>::value) {
    if (Value::IsNan(min) || Value::IsNan(max)) {
      return false;
    }
  }
  min_sign = SignOperator::Operation<T, int8_t>(min);
  max_sign = SignOperator::Operation<T, int8_t>(max);
  return true;
}

std::unique_ptr<BaseStatistics> PropagateSignStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  (void)context;
  auto& child_stats = input.child_stats;
  D_ASSERT(child_stats.size() == 1);
  auto& input_stats = child_stats[0];
  auto result = NumericStats::CreateEmpty(LogicalType::TINYINT);
  result.CopyValidity(input_stats);
  if (!input_stats.CanHaveNoNull()) {
    return result.ToUnique();
  }
  if (!NumericStats::HasMinMax(input_stats)) {
    return nullptr;
  }

  int8_t min_sign = 0;
  int8_t max_sign = 0;
  bool success = false;
  switch (input.expr.GetChildren()[0]->GetReturnType().InternalType()) {
    case PhysicalType::INT8:
      success = SignStatsBounds<int8_t>(input_stats, min_sign, max_sign);
      break;
    case PhysicalType::INT16:
      success = SignStatsBounds<int16_t>(input_stats, min_sign, max_sign);
      break;
    case PhysicalType::INT32:
      success = SignStatsBounds<int32_t>(input_stats, min_sign, max_sign);
      break;
    case PhysicalType::INT64:
      success = SignStatsBounds<int64_t>(input_stats, min_sign, max_sign);
      break;
    case PhysicalType::INT128:
      success = SignStatsBounds<hugeint_t>(input_stats, min_sign, max_sign);
      break;
    case PhysicalType::UINT8:
      success = SignStatsBounds<uint8_t>(input_stats, min_sign, max_sign);
      break;
    case PhysicalType::UINT16:
      success = SignStatsBounds<uint16_t>(input_stats, min_sign, max_sign);
      break;
    case PhysicalType::UINT32:
      success = SignStatsBounds<uint32_t>(input_stats, min_sign, max_sign);
      break;
    case PhysicalType::UINT64:
      success = SignStatsBounds<uint64_t>(input_stats, min_sign, max_sign);
      break;
    case PhysicalType::UINT128:
      success = SignStatsBounds<uhugeint_t>(input_stats, min_sign, max_sign);
      break;
    case PhysicalType::FLOAT:
      success = SignStatsBounds<float>(input_stats, min_sign, max_sign);
      break;
    case PhysicalType::DOUBLE:
      success = SignStatsBounds<double>(input_stats, min_sign, max_sign);
      break;
    default:
      return nullptr;
  }
  if (!success) {
    return nullptr;
  }

  NumericStats::SetMin(result, min_sign);
  NumericStats::SetMax(result, max_sign);
  return result.ToUnique();
}

}  // namespace
ScalarFunctionSet SignFun::GetFunctions() {
  ScalarFunctionSet sign;
  for (auto& type : LogicalType::Numeric()) {
    if (type.id() == LogicalTypeId::DECIMAL) {
      continue;
    }
    auto function = NameXArgument(
      ScalarFunction(
        {}, LogicalType::TINYINT,
        ScalarFunction::GetScalarUnaryFunctionFixedReturn<int8_t, SignOperator>(
          type)),
      type);
    function.SetStatisticsCallback(PropagateSignStats);
    sign.AddFunction(function);
  }
  return sign;
}

//===--------------------------------------------------------------------===//
// ceil
//===--------------------------------------------------------------------===//
namespace {

struct CeilOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA left) {
    return std::ceil(left);
  }
};

}  // namespace

template<typename T, typename POWERS_OF_TEN, typename OP>
static void GenericRoundFunctionDecimal(DataChunk& input,
                                        ExpressionState& state,
                                        Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  OP::template Operation<T, POWERS_OF_TEN>(
    input, DecimalType::GetScale(func_expr.GetChildren()[0]->GetReturnType()),
    result);
}

template<typename OP>
static std::unique_ptr<FunctionData> BindGenericRoundFunctionDecimal(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  // ceil essentially removes the scale
  auto& decimal_type = arguments[0]->GetReturnType();
  auto scale = DecimalType::GetScale(decimal_type);
  auto width = DecimalType::GetWidth(decimal_type);
  if (scale == 0) {
    bound_function.SetFunctionCallback(ScalarFunction::NopFunction);
  } else {
    switch (decimal_type.InternalType()) {
      case PhysicalType::INT16:
        bound_function.SetFunctionCallback(
          GenericRoundFunctionDecimal<int16_t, NumericHelper, OP>);
        break;
      case PhysicalType::INT32:
        bound_function.SetFunctionCallback(
          GenericRoundFunctionDecimal<int32_t, NumericHelper, OP>);
        break;
      case PhysicalType::INT64:
        bound_function.SetFunctionCallback(
          GenericRoundFunctionDecimal<int64_t, NumericHelper, OP>);
        break;
      default:
        bound_function.SetFunctionCallback(
          GenericRoundFunctionDecimal<hugeint_t, Hugeint, OP>);
        break;
    }
  }
  bound_function.GetArguments()[0] = decimal_type;
  bound_function.SetReturnType(LogicalType::DECIMAL(width, 0));
  return nullptr;
}

namespace {

struct CeilDecimalOperator {
  template<typename T, typename POWERS_OF_TEN_CLASS>
  static void Operation(DataChunk& input, uint8_t scale, Vector& result) {
    T power_of_ten =
      UnsafeNumericCast<T>(POWERS_OF_TEN_CLASS::POWERS_OF_TEN[scale]);
    UnaryExecutor::Execute<T, T>(input.data[0], result, [&](T input) {
      if (input <= 0) {
        // below 0 we floor the number (e.g. -10.5 -> -10)
        return UnsafeNumericCast<T>(input / power_of_ten);
      } else {
        // above 0 we ceil the number
        return UnsafeNumericCast<T>(((input - 1) / power_of_ten) + 1);
      }
    });
  }
};

}  // namespace

ScalarFunctionSet CeilFun::GetFunctions() {
  ScalarFunctionSet ceil;
  for (auto& type : LogicalType::Numeric()) {
    scalar_function_t func = nullptr;
    bind_scalar_function_t bind_func = nullptr;
    if (type.IsIntegral()) {
      // no ceil for integral numbers
      continue;
    }
    switch (type.id()) {
      case LogicalTypeId::FLOAT:
        func = ScalarFunction::UnaryFunction<float, float, CeilOperator>;
        break;
      case LogicalTypeId::DOUBLE:
        func = ScalarFunction::UnaryFunction<double, double, CeilOperator>;
        break;
      case LogicalTypeId::DECIMAL:
        bind_func = BindGenericRoundFunctionDecimal<CeilDecimalOperator>;
        break;
      default:
        throw InternalException(
          "Unimplemented numeric type for function \"ceil\"");
    }
    ceil.AddFunction(
      NameXArgument(ScalarFunction({}, type, func, bind_func), type));
  }
  ceil.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  return ceil;
}

//===--------------------------------------------------------------------===//
// floor
//===--------------------------------------------------------------------===//
namespace {

struct FloorOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA left) {
    return std::floor(left);
  }
};

struct FloorDecimalOperator {
  template<typename T, typename POWERS_OF_TEN_CLASS>
  static void Operation(DataChunk& input, uint8_t scale, Vector& result) {
    T power_of_ten =
      UnsafeNumericCast<T>(POWERS_OF_TEN_CLASS::POWERS_OF_TEN[scale]);
    UnaryExecutor::Execute<T, T>(input.data[0], result, [&](T input) {
      if (input < 0) {
        // below 0 we ceil the number (e.g. -10.5 -> -11)
        return UnsafeNumericCast<T>(((input + 1) / power_of_ten) - 1);
      } else {
        // above 0 we floor the number
        return UnsafeNumericCast<T>(input / power_of_ten);
      }
    });
  }
};

}  // namespace

ScalarFunctionSet FloorFun::GetFunctions() {
  ScalarFunctionSet floor;
  for (auto& type : LogicalType::Numeric()) {
    scalar_function_t func = nullptr;
    bind_scalar_function_t bind_func = nullptr;
    if (type.IsIntegral()) {
      // no floor for integral numbers
      continue;
    }
    switch (type.id()) {
      case LogicalTypeId::FLOAT:
        func = ScalarFunction::UnaryFunction<float, float, FloorOperator>;
        break;
      case LogicalTypeId::DOUBLE:
        func = ScalarFunction::UnaryFunction<double, double, FloorOperator>;
        break;
      case LogicalTypeId::DECIMAL:
        bind_func = BindGenericRoundFunctionDecimal<FloorDecimalOperator>;
        break;
      default:
        throw InternalException(
          "Unimplemented numeric type for function \"floor\"");
    }
    floor.AddFunction(
      NameXArgument(ScalarFunction({}, type, func, bind_func), type));
  }
  floor.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  return floor;
}

//===--------------------------------------------------------------------===//
// trunc
//===--------------------------------------------------------------------===//
namespace {

struct RoundPrecisionFunctionData : public FunctionData {
  RoundPrecisionFunctionData(int32_t target_scale, uint8_t source_width,
                             bool check_overflow)
    : target_scale(target_scale),
      source_width(source_width),
      check_overflow(check_overflow) {}

  int32_t target_scale;
  uint8_t source_width;
  bool check_overflow;

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<RoundPrecisionFunctionData>(
      target_scale, source_width, check_overflow);
  }

  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<RoundPrecisionFunctionData>(other_p);
    return target_scale == other.target_scale &&
           source_width == other.source_width &&
           check_overflow == other.check_overflow;
  }
};

template<typename T, typename POWERS_OF_TEN, typename OP>
void GenericRoundPrecisionDecimal(DataChunk& input, ExpressionState& state,
                                  Vector& result) {
  OP::template Operation<T, POWERS_OF_TEN>(input, state, result);
}

template<typename NEGOP, typename POSOP, bool CAN_CARRY = false>
std::unique_ptr<FunctionData> BindDecimalRoundPrecision(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  auto& decimal_type = arguments[0]->GetReturnType();
  auto val = input.GetNonNullConstant(1).DefaultCastAs(LogicalType::INTEGER);
  // our new precision becomes the round value
  // e.g. ROUND(DECIMAL(18,3), 1) -> DECIMAL(18,1)
  // but ONLY if the round value is positive
  // if it is negative the scale becomes zero
  // i.e. ROUND(DECIMAL(18,3), -1) -> DECIMAL(18,0)
  int32_t round_value = IntegerValue::Get(val);
  uint8_t target_scale;
  auto width = DecimalType::GetWidth(decimal_type);
  auto scale = DecimalType::GetScale(decimal_type);
  auto result_width = width;
  auto argument_type = decimal_type;
  bool check_overflow = false;
  if (round_value < 0) {
    target_scale = 0;
    if (CAN_CARRY && scale == 0 && round_value >= -int32_t(width)) {
      if (result_width < Decimal::MAX_WIDTH_DECIMAL) {
        result_width++;
      } else {
        check_overflow = true;
      }
    }
    auto result_type = LogicalType::DECIMAL(result_width, target_scale);
    switch (result_type.InternalType()) {
      case PhysicalType::INT16:
        bound_function.SetFunctionCallback(
          GenericRoundPrecisionDecimal<int16_t, NumericHelper, NEGOP>);
        break;
      case PhysicalType::INT32:
        bound_function.SetFunctionCallback(
          GenericRoundPrecisionDecimal<int32_t, NumericHelper, NEGOP>);
        break;
      case PhysicalType::INT64:
        bound_function.SetFunctionCallback(
          GenericRoundPrecisionDecimal<int64_t, NumericHelper, NEGOP>);
        break;
      default:
        bound_function.SetFunctionCallback(
          GenericRoundPrecisionDecimal<hugeint_t, Hugeint, NEGOP>);
        break;
    }
    if (result_type.InternalType() != decimal_type.InternalType()) {
      argument_type = LogicalType::DECIMAL(result_width, scale);
    }
  } else {
    if (round_value >= (int32_t)scale) {
      // if round_value is bigger than or equal to scale we do nothing
      bound_function.SetFunctionCallback(ScalarFunction::NopFunction);
      target_scale = scale;
    } else {
      target_scale = NumericCast<uint8_t>(round_value);
      switch (decimal_type.InternalType()) {
        case PhysicalType::INT16:
          bound_function.SetFunctionCallback(
            GenericRoundPrecisionDecimal<int16_t, NumericHelper, POSOP>);
          break;
        case PhysicalType::INT32:
          bound_function.SetFunctionCallback(
            GenericRoundPrecisionDecimal<int32_t, NumericHelper, POSOP>);
          break;
        case PhysicalType::INT64:
          bound_function.SetFunctionCallback(
            GenericRoundPrecisionDecimal<int64_t, NumericHelper, POSOP>);
          break;
        default:
          bound_function.SetFunctionCallback(
            GenericRoundPrecisionDecimal<hugeint_t, Hugeint, POSOP>);
          break;
      }
    }
  }
  bound_function.GetArguments()[0] = argument_type;
  bound_function.SetReturnType(
    LogicalType::DECIMAL(result_width, target_scale));
  return std::make_unique<RoundPrecisionFunctionData>(round_value, width,
                                                      check_overflow);
}

struct DecimalPower {
  static constexpr int64_t kMostExactDigits = 22;

  double value;
  double inverse;
  double inverse_rest;
  double whole_from;

  double Divide(double dividend) const {
    return std::fma(dividend, inverse, dividend * inverse_rest);
  }
};

const DecimalPower& ExactDecimalPower(int64_t digits) {
  static const auto kPowers = [] {
    std::array<DecimalPower, DecimalPower::kMostExactDigits + 1> powers;
    for (size_t i = 0; i < powers.size(); ++i) {
      const double value = NumericHelper::DOUBLE_POWERS_OF_TEN[i];
      const double inverse = 1 / value;
      const double whole_from = 0x1p52 / value;
      powers[i] = {
        .value = value,
        .inverse = inverse,
        .inverse_rest = std::fma(-inverse, value, 1.0) / value,
        .whole_from = std::fma(whole_from, value, -0x1p52) < 0
                        ? std::nextafter(whole_from, 0x1p53)
                        : whole_from,
      };
    }
    return powers;
  }();
  SDB_ASSERT(digits <= DecimalPower::kMostExactDigits);
  return kPowers[digits];
}

struct RoundTowardZero {
  static double Nearest(double value) { return std::trunc(value); }
  static double NearestProduct(double size, const DecimalPower& power) {
    return std::trunc(size * power.value);
  }
  static double NearestQuotient(double size, const DecimalPower& power) {
    const double whole = std::trunc(power.Divide(size));
    return whole - (std::fma(-whole, power.value, size) < 0 ? 1.0 : 0.0);
  }
};

template<typename ROUND_POLICY>
struct RoundOperatorPrecision {
  template<bool BeforePoint, typename T>
  IRS_FORCE_INLINE static T Round(T input, const DecimalPower& power) {
    const double value = input;
    const double size = std::abs(value);
    if (!(size < (BeforePoint ? 0x1p53 * power.value : 2 * power.whole_from))) {
      return input;
    }
    const double rounded =
      BeforePoint ? ROUND_POLICY::NearestQuotient(size, power) * power.value
                  : power.Divide(ROUND_POLICY::NearestProduct(size, power));
    return static_cast<T>(std::copysign(rounded, value));
  }

  template<bool BeforePoint, typename T>
  static T RoundFar(T input, double power_of_ten) {
    const double scaled =
      BeforePoint ? input / power_of_ten : input * power_of_ten;
    if (!(std::abs(scaled) < 0x1p53)) {
      return input;
    }
    const double nearest = ROUND_POLICY::Nearest(scaled);
    const auto rounded =
      static_cast<T>(BeforePoint && nearest != 0 ? nearest * power_of_ten
                                                 : nearest / power_of_ten);
    return std::isinf(rounded) ? input : rounded;
  }

  template<typename T, typename, typename>
  static T Operation(T input, int32_t precision) {
    const auto digits = std::abs(int64_t{precision});
    return irs::Resolve(
      precision < 0, [&]<bool BeforePoint>() IRS_FORCE_INLINE {
        return digits <= DecimalPower::kMostExactDigits
                 ? Round<BeforePoint>(input, ExactDecimalPower(digits))
                 : RoundFar<BeforePoint>(input, std::pow(10, digits));
      });
  }
};

template<typename T, typename ROUND_POLICY>
void RoundPrecisionFunction(DataChunk& input, ExpressionState& state,
                            Vector& result) {
  using OP = RoundOperatorPrecision<ROUND_POLICY>;
  auto& precision_vector = input.data[1];
  if (precision_vector.GetVectorType() != VectorType::CONSTANT_VECTOR ||
      ConstantVector::IsNull(precision_vector)) {
    BinaryExecutor::ExecuteStandard<T, int32_t, T, OP>(
      input.data[0], precision_vector, result);
    return;
  }
  const auto precision = ConstantVector::GetData<int32_t>(precision_vector)[0];
  const auto digits = std::abs(int64_t{precision});
  irs::Resolve(precision < 0, [&]<bool BeforePoint>() IRS_FORCE_INLINE {
    if (digits > DecimalPower::kMostExactDigits) {
      UnaryExecutor::Execute<T, T>(
        input.data[0], result, [power_of_ten = std::pow(10, digits)](T value) {
          return OP::template RoundFar<BeforePoint>(value, power_of_ten);
        });
      return;
    }
    const auto& power = ExactDecimalPower(digits);
    UnaryExecutor::Execute<T, T>(
      input.data[0], result,
      absl::Overload{
        [&](T value) { return OP::template Round<BeforePoint>(value, power); },
        [&](const T* values, idx_t count, T* rounded) {
          irs::WithAvx512([&]() IRS_FORCE_INLINE {
            const auto batch_power = power;
            for (idx_t row = 0; row < count; ++row) {
              rounded[row] =
                OP::template Round<BeforePoint>(values[row], batch_power);
            }
          });
          return true;
        },
      });
  });
}

struct TruncOperator {
  // Integer truncation is a NOP
  template<typename TA, typename TR>
  static inline TR Operation(TA left) {
    return std::trunc(left);
  }
};

struct TruncDecimalOperator {
  template<typename T, typename POWERS_OF_TEN_CLASS>
  static void Operation(DataChunk& input, uint8_t scale, Vector& result) {
    T power_of_ten =
      UnsafeNumericCast<T>(POWERS_OF_TEN_CLASS::POWERS_OF_TEN[scale]);
    UnaryExecutor::Execute<T, T>(input.data[0], result, [&](T input) {
      // Always floor
      return UnsafeNumericCast<T>((input / power_of_ten));
    });
  }
};

struct TruncDecimalNegativePrecisionOperator {
  template<typename T, typename POWERS_OF_TEN_CLASS>
  static void Operation(DataChunk& input, ExpressionState& state,
                        Vector& result) {
    auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
    auto& info = downCast<RoundPrecisionFunctionData>(*func_expr.BindInfo());
    auto source_scale =
      DecimalType::GetScale(func_expr.GetChildren()[0]->GetReturnType());
    auto width =
      DecimalType::GetWidth(func_expr.GetChildren()[0]->GetReturnType());
    if (info.target_scale <= -int32_t(width - source_scale)) {
      UnaryExecutor::Execute<T, T>(input.data[0], result,
                                   [](T) { return T{0}; });
      return;
    }
    T divide_power_of_ten = UnsafeNumericCast<T>(
      POWERS_OF_TEN_CLASS::POWERS_OF_TEN[-info.target_scale + source_scale]);
    T multiply_power_of_ten = UnsafeNumericCast<T>(
      POWERS_OF_TEN_CLASS::POWERS_OF_TEN[-info.target_scale]);

    UnaryExecutor::Execute<T, T>(input.data[0], result, [&](T input) {
      return UnsafeNumericCast<T>(input / divide_power_of_ten *
                                  multiply_power_of_ten);
    });
  }
};

struct TruncDecimalPositivePrecisionOperator {
  template<typename T, typename POWERS_OF_TEN_CLASS>
  static void Operation(DataChunk& input, ExpressionState& state,
                        Vector& result) {
    auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
    auto& info = downCast<RoundPrecisionFunctionData>(*func_expr.BindInfo());
    auto source_scale =
      DecimalType::GetScale(func_expr.GetChildren()[0]->GetReturnType());
    T power_of_ten = UnsafeNumericCast<T>(
      POWERS_OF_TEN_CLASS::POWERS_OF_TEN[source_scale - info.target_scale]);
    UnaryExecutor::Execute<T, T>(input.data[0], result, [&](T input) {
      return UnsafeNumericCast<T>(input / power_of_ten);
    });
  }
};

template<typename T>
T PowerOfTen(int32_t exponent) {
  if constexpr (sizeof(T) <= sizeof(uint64_t)) {
    return static_cast<T>(NumberText::POW10[exponent]);
  } else {
    return DecimalCastTraits<T>::POWERS_OF_TEN_CLASS::POWERS_OF_TEN[exponent];
  }
}

struct TruncIntegerOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA input, TB precision) {
    if (precision >= 0) {
      return input;
    }
    if (precision <= -static_cast<TB>(NumericLimits<TA>::Digits())) {
      return 0;
    }
    return static_cast<TR>(input - input % PowerOfTen<TA>(-precision));
  }
};

}  // namespace

ScalarFunctionSet TruncFun::GetFunctions() {
  ScalarFunctionSet trunc;
  for (auto& type : LogicalType::Numeric()) {
    scalar_function_t trunc_func = nullptr;
    scalar_function_t trunc_prec_func = nullptr;
    bind_scalar_function_t bind_func = nullptr;
    bind_scalar_function_t bind_prec_func = nullptr;
    // Truncation of integers gets generated by some tools (e.g.,
    // Tableau/JDBC:Postgres)
    switch (type.id()) {
      case LogicalTypeId::FLOAT:
        trunc_func = ScalarFunction::UnaryFunction<float, float, TruncOperator>;
        trunc_prec_func = RoundPrecisionFunction<float, RoundTowardZero>;
        break;
      case LogicalTypeId::DOUBLE:
        trunc_func =
          ScalarFunction::UnaryFunction<double, double, TruncOperator>;
        trunc_prec_func = RoundPrecisionFunction<double, RoundTowardZero>;
        break;
      case LogicalTypeId::DECIMAL:
        bind_func = BindGenericRoundFunctionDecimal<TruncDecimalOperator>;
        bind_prec_func =
          BindDecimalRoundPrecision<TruncDecimalNegativePrecisionOperator,
                                    TruncDecimalPositivePrecisionOperator>;
        break;
      case LogicalTypeId::TINYINT:
        trunc_func = ScalarFunction::NopFunction;
        trunc_prec_func =
          ScalarFunction::BinaryFunction<int8_t, int32_t, int8_t,
                                         TruncIntegerOperator>;
        break;
      case LogicalTypeId::SMALLINT:
        trunc_func = ScalarFunction::NopFunction;
        trunc_prec_func =
          ScalarFunction::BinaryFunction<int16_t, int32_t, int16_t,
                                         TruncIntegerOperator>;
        break;
      case LogicalTypeId::INTEGER:
        trunc_func = ScalarFunction::NopFunction;
        trunc_prec_func =
          ScalarFunction::BinaryFunction<int32_t, int32_t, int32_t,
                                         TruncIntegerOperator>;
        break;
      case LogicalTypeId::BIGINT:
        trunc_func = ScalarFunction::NopFunction;
        trunc_prec_func =
          ScalarFunction::BinaryFunction<int64_t, int32_t, int64_t,
                                         TruncIntegerOperator>;
        break;
      case LogicalTypeId::HUGEINT:
        trunc_func = ScalarFunction::NopFunction;
        trunc_prec_func =
          ScalarFunction::BinaryFunction<hugeint_t, int32_t, hugeint_t,
                                         TruncIntegerOperator>;
        break;
      case LogicalTypeId::UTINYINT:
        trunc_func = ScalarFunction::NopFunction;
        trunc_prec_func =
          ScalarFunction::BinaryFunction<uint8_t, int32_t, uint8_t,
                                         TruncIntegerOperator>;
        break;
      case LogicalTypeId::USMALLINT:
        trunc_func = ScalarFunction::NopFunction;
        trunc_prec_func =
          ScalarFunction::BinaryFunction<uint16_t, int32_t, uint16_t,
                                         TruncIntegerOperator>;
        break;
      case LogicalTypeId::UINTEGER:
        trunc_func = ScalarFunction::NopFunction;
        trunc_prec_func =
          ScalarFunction::BinaryFunction<uint32_t, int32_t, uint32_t,
                                         TruncIntegerOperator>;
        break;
      case LogicalTypeId::UBIGINT:
        trunc_func = ScalarFunction::NopFunction;
        trunc_prec_func =
          ScalarFunction::BinaryFunction<uint64_t, int32_t, uint64_t,
                                         TruncIntegerOperator>;
        break;
      case LogicalTypeId::UHUGEINT:
        trunc_func = ScalarFunction::NopFunction;
        trunc_prec_func =
          ScalarFunction::BinaryFunction<uhugeint_t, int32_t, uhugeint_t,
                                         TruncIntegerOperator>;
        break;
      default:
        throw InternalException(
          "Unimplemented numeric type for function \"trunc\"");
    }
    trunc.AddFunction(
      NameXArgument(ScalarFunction({}, type, trunc_func, bind_func), type));
    trunc.AddFunction(NameXPrecisionArguments(
      ScalarFunction({}, type, trunc_prec_func, bind_prec_func), type));
  }
  trunc.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  return trunc;
}

//===--------------------------------------------------------------------===//
// round
//===--------------------------------------------------------------------===//
namespace {

template<typename T, typename ROUND_POLICY>
inline T RoundDivide(T input, T power_of_ten) {
  // power_of_ten is ten raised to the digits being dropped and is at least ten
  // because the binder replaces round with ScalarFunction::NopFunction if the
  // round would not drop digits
  D_ASSERT(power_of_ten >= 10);
  T quotient;
  T remainder;
  if constexpr (std::is_same<T, hugeint_t>::value) {
    // hugeint division and modulo both run a full DivMod and discard half of
    // the result
    quotient = Hugeint::DivMod(input, power_of_ten, remainder);
  } else {
    quotient = UnsafeNumericCast<T>(input / power_of_ten);
    remainder = UnsafeNumericCast<T>(input % power_of_ten);
  }
  if (remainder < 0) {
    remainder = UnsafeNumericCast<T>(-remainder);
  }
  T half = UnsafeNumericCast<T>(power_of_ten / 2);
  if (remainder > half ||
      (remainder == half && ROUND_POLICY::RoundsAway(quotient))) {
    quotient = UnsafeNumericCast<T>(input < 0 ? quotient - 1 : quotient + 1);
  }
  return quotient;
}

struct RoundHalfAwayFromZero {
  static constexpr const char* Name = "ROUND";

  static double Nearest(double value) { return std::round(value); }
  static double NearestProduct(double size, const DecimalPower& power) {
    const bool has_fraction = size < power.whole_from;
    const double even = has_fraction ? 0x1p52 : 0;
    const double odd = has_fraction ? 0x1p52 + 1 : 1;
    const auto ties_to_even =
      std::bit_cast<uint64_t>(std::fma(size, power.value, even));
    const auto ties_to_odd =
      std::bit_cast<uint64_t>(std::fma(size, power.value, odd));
    return std::bit_cast<double>((ties_to_even + ties_to_odd) / 2) - even;
  }
  static double NearestQuotient(double size, const DecimalPower& power) {
    const double whole = std::trunc(power.Divide(size));
    const double rest = std::fma(-whole, power.value, size);
    return whole + (rest >= 0.5 * power.value ? 1.0 : 0.0);
  }
  template<typename T>
  static bool RoundsAway(T) {
    return true;
  }
};

struct RoundHalfToEven {
  static constexpr const char* Name = "ROUND_EVEN";

  static double Nearest(double value) { return std::nearbyint(value); }
  static double NearestProduct(double size, const DecimalPower& power) {
    const double even = size < power.whole_from ? 0x1p52 : 0;
    return std::fma(size, power.value, even) - even;
  }
  static double NearestQuotient(double size, const DecimalPower& power) {
    const double nearest = std::nearbyint(power.Divide(size));
    const double rest = std::fma(-nearest, power.value, size);
    const double half = 0.5 * power.value;
    return nearest + (rest > half ? 1.0 : 0.0) - (rest < -half ? 1.0 : 0.0);
  }
  template<typename T>
  static bool RoundsAway(T quotient) {
    return quotient % 2 != 0;
  }
};

struct RoundOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    double rounded_value = round(input);
    if (std::isinf(rounded_value) || std::isnan(rounded_value)) {
      return input;
    }
    return LossyNumericCast<TR>(rounded_value);
  }
};

struct RoundDecimalOperator {
  template<typename T, typename POWERS_OF_TEN_CLASS>
  static void Operation(DataChunk& input, uint8_t scale, Vector& result) {
    T power_of_ten =
      UnsafeNumericCast<T>(POWERS_OF_TEN_CLASS::POWERS_OF_TEN[scale]);
    T addition = power_of_ten / 2;
    // regular round rounds towards the nearest number
    // in case of a tie we round away from zero
    // i.e. -10.5 -> -11, 10.5 -> 11
    // we implement this by adding (positive) or subtracting (negative) 0.5
    // and then flooring the number
    // e.g. 10.5 + 0.5 = 11, floor(11) = 11
    //      10.4 + 0.5 = 10.9, floor(10.9) = 10
    UnaryExecutor::Execute<T, T>(input.data[0], result, [&](T input) {
      if (input < 0) {
        input -= addition;
      } else {
        input += addition;
      }
      return UnsafeNumericCast<T>(input / power_of_ten);
    });
  }
};

[[noreturn]] IRS_NO_INLINE void ThrowRoundOverflow(std::string_view function,
                                                   std::string_view type) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                  ERR_MSG("Overflow in ", function, " of ", type));
}

template<typename ROUND_POLICY>
struct RoundIntegerOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA input, TB precision) {
    if (precision >= 0) {
      // Rounding integers to higher precision is a NOP
      return input;
    }
    if (precision <= -Hugeint::CACHED_POWERS_OF_TEN) {
      return 0;
    }
    const auto power_of_ten = Hugeint::POWERS_OF_TEN[-precision];
    const auto half = power_of_ten / 2;
    hugeint_t wide_input = 0;
    if constexpr (std::is_same<TA, hugeint_t>::value) {
      wide_input = input;
    } else {
      wide_input = Hugeint::Convert(input);
    }
    auto rounded = wide_input / power_of_ten;
    const auto remainder = wide_input % power_of_ten;
    if (remainder > half ||
        (remainder == half && ROUND_POLICY::RoundsAway(rounded))) {
      rounded = Hugeint::Add(rounded, 1);
    } else if (remainder < -half ||
               (remainder == -half && ROUND_POLICY::RoundsAway(rounded))) {
      rounded = Hugeint::Subtract(rounded, 1);
    }
    if (rounded == 0) {
      return 0;
    }
    hugeint_t rounded_value = 0;
    TR result;
    if (!Hugeint::TryMultiply(rounded, power_of_ten, rounded_value) ||
        !TryCast::Operation(rounded_value, result)) {
      ThrowRoundOverflow(ROUND_POLICY::Name, "integer");
    }
    return result;
  }
};

}  // namespace

template<typename ROUND_POLICY>
struct DecimalRoundNegativePrecisionOperator {
  template<typename T, typename POWERS_OF_TEN_CLASS>
  static void Operation(DataChunk& input, ExpressionState& state,
                        Vector& result) {
    auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
    auto& info = downCast<RoundPrecisionFunctionData>(*func_expr.BindInfo());
    auto source_scale =
      DecimalType::GetScale(func_expr.GetChildren()[0]->GetReturnType());
    if (info.target_scale < -int32_t(info.source_width - source_scale)) {
      UnaryExecutor::Execute<T, T>(input.data[0], result,
                                   [](T) { return T{0}; });
      return;
    }
    T divide_power_of_ten = UnsafeNumericCast<T>(
      POWERS_OF_TEN_CLASS::POWERS_OF_TEN[-info.target_scale + source_scale]);
    T multiply_power_of_ten = UnsafeNumericCast<T>(
      POWERS_OF_TEN_CLASS::POWERS_OF_TEN[-info.target_scale]);
    const bool check_overflow = info.check_overflow;

    UnaryExecutor::Execute<T, T>(input.data[0], result, [&](T input) {
      auto rounded = UnsafeNumericCast<T>(
        RoundDivide<T, ROUND_POLICY>(input, divide_power_of_ten) *
        multiply_power_of_ten);
      if constexpr (std::is_same_v<T, hugeint_t>) {
        if (check_overflow && !Decimal::FitsInt128Width(rounded)) {
          ThrowRoundOverflow(ROUND_POLICY::Name, "DECIMAL(38)");
        }
      }
      return rounded;
    });
  }
};

template<typename ROUND_POLICY>
struct DecimalRoundPositivePrecisionOperator {
  template<typename T, typename POWERS_OF_TEN_CLASS>
  static void Operation(DataChunk& input, ExpressionState& state,
                        Vector& result) {
    auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
    auto& info = downCast<RoundPrecisionFunctionData>(*func_expr.BindInfo());
    auto source_scale =
      DecimalType::GetScale(func_expr.GetChildren()[0]->GetReturnType());
    T power_of_ten = UnsafeNumericCast<T>(
      POWERS_OF_TEN_CLASS::POWERS_OF_TEN[source_scale - info.target_scale]);
    UnaryExecutor::Execute<T, T>(input.data[0], result, [&](T input) {
      return RoundDivide<T, ROUND_POLICY>(input, power_of_ten);
    });
  }
};

ScalarFunctionSet RoundFun::GetFunctions() {
  ScalarFunctionSet round;
  for (auto& type : LogicalType::Numeric()) {
    scalar_function_t round_prec_func = nullptr;
    scalar_function_t round_func = nullptr;
    bind_scalar_function_t bind_func = nullptr;
    bind_scalar_function_t bind_prec_func = nullptr;
    switch (type.id()) {
      case LogicalTypeId::FLOAT:
        round_func = ScalarFunction::UnaryFunction<float, float, RoundOperator>;
        round_prec_func = RoundPrecisionFunction<float, RoundHalfAwayFromZero>;
        break;
      case LogicalTypeId::DOUBLE:
        round_func =
          ScalarFunction::UnaryFunction<double, double, RoundOperator>;
        round_prec_func = RoundPrecisionFunction<double, RoundHalfAwayFromZero>;
        break;
      case LogicalTypeId::DECIMAL:
        bind_func = BindGenericRoundFunctionDecimal<RoundDecimalOperator>;
        bind_prec_func = BindDecimalRoundPrecision<
          DecimalRoundNegativePrecisionOperator<RoundHalfAwayFromZero>,
          DecimalRoundPositivePrecisionOperator<RoundHalfAwayFromZero>, true>;
        break;
      case LogicalTypeId::TINYINT:
        round_func = ScalarFunction::NopFunction;
        round_prec_func = ScalarFunction::BinaryFunction<
          int8_t, int32_t, int8_t, RoundIntegerOperator<RoundHalfAwayFromZero>>;
        break;
      case LogicalTypeId::SMALLINT:
        round_func = ScalarFunction::NopFunction;
        round_prec_func = ScalarFunction::BinaryFunction<
          int16_t, int32_t, int16_t,
          RoundIntegerOperator<RoundHalfAwayFromZero>>;
        break;
      case LogicalTypeId::INTEGER:
        round_func = ScalarFunction::NopFunction;
        round_prec_func = ScalarFunction::BinaryFunction<
          int32_t, int32_t, int32_t,
          RoundIntegerOperator<RoundHalfAwayFromZero>>;
        break;
      case LogicalTypeId::BIGINT:
        round_func = ScalarFunction::NopFunction;
        round_prec_func = ScalarFunction::BinaryFunction<
          int64_t, int32_t, int64_t,
          RoundIntegerOperator<RoundHalfAwayFromZero>>;
        break;
      case LogicalTypeId::HUGEINT:
        round_func = ScalarFunction::NopFunction;
        round_prec_func = ScalarFunction::BinaryFunction<
          hugeint_t, int32_t, hugeint_t,
          RoundIntegerOperator<RoundHalfAwayFromZero>>;
        break;
      default:
        if (type.IsIntegral()) {
          // no round for integral numbers
          continue;
        }
        throw InternalException(
          "Unimplemented numeric type for function \"round\"");
    }
    auto round_function =
      NameXArgument(ScalarFunction({}, type, round_func, bind_func), type);
    auto round_prec_function = NameXPrecisionArguments(
      ScalarFunction({}, type, round_prec_func, bind_prec_func), type);
    if (type.id() == LogicalTypeId::DECIMAL) {
      // rounding a DECIMAL can overflow
      round_function.SetFallible();
      round_prec_function.SetFallible();
    } else if (type.IsIntegral()) {
      // rounding an integer to a negative precision can overflow
      round_prec_function.SetFallible();
    }
    round.AddFunction(std::move(round_function));
    round.AddFunction(std::move(round_prec_function));
  }
  round.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  return round;
}

//===--------------------------------------------------------------------===//
// round_even
//===--------------------------------------------------------------------===//
ScalarFunctionSet RoundEvenFun::GetFunctions() {
  ScalarFunctionSet round_even;
  for (auto& type : LogicalType::Numeric()) {
    scalar_function_t round_prec_func = nullptr;
    bind_scalar_function_t bind_prec_func = nullptr;
    switch (type.id()) {
      case LogicalTypeId::FLOAT:
        round_prec_func = RoundPrecisionFunction<float, RoundHalfToEven>;
        break;
      case LogicalTypeId::DOUBLE:
        round_prec_func = RoundPrecisionFunction<double, RoundHalfToEven>;
        break;
      case LogicalTypeId::DECIMAL:
        bind_prec_func = BindDecimalRoundPrecision<
          DecimalRoundNegativePrecisionOperator<RoundHalfToEven>,
          DecimalRoundPositivePrecisionOperator<RoundHalfToEven>, true>;
        break;
      case LogicalTypeId::TINYINT:
        round_prec_func =
          ScalarFunction::BinaryFunction<int8_t, int32_t, int8_t,
                                         RoundIntegerOperator<RoundHalfToEven>>;
        break;
      case LogicalTypeId::SMALLINT:
        round_prec_func =
          ScalarFunction::BinaryFunction<int16_t, int32_t, int16_t,
                                         RoundIntegerOperator<RoundHalfToEven>>;
        break;
      case LogicalTypeId::INTEGER:
        round_prec_func =
          ScalarFunction::BinaryFunction<int32_t, int32_t, int32_t,
                                         RoundIntegerOperator<RoundHalfToEven>>;
        break;
      case LogicalTypeId::BIGINT:
        round_prec_func =
          ScalarFunction::BinaryFunction<int64_t, int32_t, int64_t,
                                         RoundIntegerOperator<RoundHalfToEven>>;
        break;
      case LogicalTypeId::HUGEINT:
        round_prec_func =
          ScalarFunction::BinaryFunction<hugeint_t, int32_t, hugeint_t,
                                         RoundIntegerOperator<RoundHalfToEven>>;
        break;
      default:
        if (type.IsIntegral()) {
          // no round for integral numbers
          continue;
        }
        throw InternalException(
          "Unimplemented numeric type for function \"round_even\"");
    }
    auto round_even_function = NameXPrecisionArguments(
      ScalarFunction({}, type, round_prec_func, bind_prec_func), type);
    if (type.id() == LogicalTypeId::DECIMAL) {
      // rounding a DECIMAL can overflow
      round_even_function.SetFallible();
    } else if (type.IsIntegral()) {
      // rounding an integer to a negative precision can overflow
      round_even_function.SetFallible();
    }
    round_even.AddFunction(std::move(round_even_function));
  }
  round_even.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  return round_even;
}

//===--------------------------------------------------------------------===//
// exp
//===--------------------------------------------------------------------===//
namespace {

struct ExpOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA left) {
    auto result = std::exp(left);
    if (result != 0 && std::isfinite(result)) {
      return result;
    }
    if (std::isfinite(left)) {
      if (result == 0) {
        throw OutOfRangeException("value out of range: underflow");
      }
      throw OutOfRangeException("value out of range: overflow");
    }
    return result;
  }
};

struct IEEEExpOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA left) {
    return std::exp(left);
  }
};

}  // namespace

ScalarFunction ExpFun::GetFunction() {
  auto func = NameXArgument(
    ScalarFunction({}, LogicalType::DOUBLE, nullptr,
                   BindIEEEFloatingUnary<ExpOperator, IEEEExpOperator>),
    LogicalType::DOUBLE);
  func.SetFallible();
  return func;
}

//===--------------------------------------------------------------------===//
// pow
//===--------------------------------------------------------------------===//
namespace {

struct PowOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA base, TB exponent) {
    if (base == 0.0 && exponent < 0.0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_ARGUMENT_FOR_POWER_FUNCTION),
                      ERR_MSG("zero raised to a negative power is undefined"));
    }
    auto result = std::pow(base, exponent);
    if (result != 0.0 && std::isfinite(result)) {
      return result;
    }
    if (base < 0.0 && !std::isnan(exponent) &&
        std::floor(exponent) != exponent) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_ARGUMENT_FOR_POWER_FUNCTION),
                      ERR_MSG("a negative number raised to a non-integer power "
                              "yields a complex result"));
    }
    if (std::isfinite(base) && std::isfinite(exponent)) {
      if (result == 0.0) {
        if (base != 0.0) {
          throw OutOfRangeException("value out of range: underflow");
        }
      } else {
        throw OutOfRangeException("value out of range: overflow");
      }
    }
    return result;
  }
};

struct IEEEPowOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA base, TB exponent) {
    return std::pow(base, exponent);
  }
};

std::unique_ptr<BaseStatistics> PropagatePowStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  D_ASSERT(input.child_stats.size() == 2);
  auto& base_stats = input.child_stats[0];
  auto& exponent_stats = input.child_stats[1];
  if (!NumericStats::HasMinMax(exponent_stats)) {
    return nullptr;
  }

  auto exponent_min = NumericStats::GetMinUnsafe<double>(exponent_stats);
  auto exponent_max = NumericStats::GetMaxUnsafe<double>(exponent_stats);
  double result_min;
  double result_max;
  if (exponent_min == 0 && exponent_max == 0) {
    result_min = 1;
    result_max = 1;
  } else {
    if (!Value::IsFinite(exponent_min) || exponent_min != exponent_max ||
        exponent_min < 0 || std::trunc(exponent_min) != exponent_min) {
      return nullptr;
    }
    if (!NumericStats::HasMinMax(base_stats)) {
      return nullptr;
    }
    auto base_min = NumericStats::GetMinUnsafe<double>(base_stats);
    auto base_max = NumericStats::GetMaxUnsafe<double>(base_stats);
    // Positive integer exponents have safe bounds across the complete finite
    // base domain
    if (!Value::IsFinite(base_min) || !Value::IsFinite(base_max)) {
      return nullptr;
    }
    auto power_min = std::pow(base_min, exponent_min);
    auto power_max = std::pow(base_max, exponent_min);
    if (!Value::IsFinite(power_min) || !Value::IsFinite(power_max)) {
      return nullptr;
    }
    // Odd powers preserve order; even powers decrease toward zero and increase
    // away from zero
    if (std::fmod(exponent_min, 2) != 0) {
      result_min = power_min;
      result_max = power_max;
    } else if (base_min <= 0 && base_max >= 0) {
      result_min = 0;
      result_max = std::max(power_max, power_min);
    } else if (base_max < 0) {
      result_min = power_max;
      result_max = power_min;
    } else {
      result_min = power_min;
      result_max = power_max;
    }
  }

  auto result = NumericStats::CreateEmpty(input.expr.GetReturnType());
  NumericStats::SetMin(result, Value::DOUBLE(result_min));
  NumericStats::SetMax(result, Value::DOUBLE(result_max));
  result.CombineValidity(base_stats, exponent_stats);
  return result.ToUnique();
}

}  // namespace
ScalarFunction PowOperatorFun::GetFunction() {
  ScalarFunction function({}, LogicalType::DOUBLE, nullptr,
                          BindIEEEFloatingBinary<PowOperator, IEEEPowOperator>);
  function.GetSignature()
    .AddParameter("x", LogicalType::DOUBLE)
    .AddParameter("y", LogicalType::DOUBLE);
  function.SetStatisticsCallback(PropagatePowStats);
  function.SetFallible();
  return function;
}

//===--------------------------------------------------------------------===//
// sqrt
//===--------------------------------------------------------------------===//
namespace {

struct SqrtOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    if (input < 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_ARGUMENT_FOR_POWER_FUNCTION),
                      ERR_MSG("cannot take square root of a negative number"));
    }
    return std::sqrt(input);
  }
};

struct IEEESqrtOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    return std::sqrt(input);
  }
};

}  // namespace

ScalarFunction SqrtFun::GetFunction() {
  auto function = NameXArgument(
    ScalarFunction({}, LogicalType::DOUBLE, nullptr,
                   BindIEEEFloatingUnary<SqrtOperator, IEEESqrtOperator>),
    LogicalType::DOUBLE);
  function.SetFallible();
  function.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  return function;
}

//===--------------------------------------------------------------------===//
// cbrt
//===--------------------------------------------------------------------===//
namespace {

struct CbRtOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA left) {
    return std::cbrt(left);
  }
};

}  // namespace

ScalarFunction CbrtFun::GetFunction() {
  auto func = NameXArgument(
    ScalarFunction({}, LogicalType::DOUBLE,
                   ScalarFunction::UnaryFunction<double, double, CbRtOperator>),
    LogicalType::DOUBLE);
  func.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  return func;
}

//===--------------------------------------------------------------------===//
// ln
//===--------------------------------------------------------------------===//
namespace {

template<typename OP>
struct PositiveInputWrapper {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(INPUT_TYPE input) {
    if (input <= 0) [[unlikely]] {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_ARGUMENT_FOR_LOG),
                      ERR_MSG("cannot take logarithm of ",
                              input == 0 ? "zero" : "a negative number"));
    }
    return OP::template Operation<INPUT_TYPE, RESULT_TYPE>(input);
  }
};

struct IEEELnOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    return std::log(input);
  }
};
using LnOperator = PositiveInputWrapper<IEEELnOperator>;

}  // namespace
ScalarFunction LnFun::GetFunction() {
  auto function = NameXArgument(
    ScalarFunction({}, LogicalType::DOUBLE, nullptr,
                   BindIEEEFloatingUnary<LnOperator, IEEELnOperator>),
    LogicalType::DOUBLE);
  function.SetFallible();
  function.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  return function;
}

//===--------------------------------------------------------------------===//
// log
//===--------------------------------------------------------------------===//
namespace {

struct IEEELog10Operator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    return std::log10(input);
  }
};
using Log10Operator = PositiveInputWrapper<IEEELog10Operator>;

}  // namespace

ScalarFunction Log10Fun::GetFunction() {
  auto function = NameXArgument(
    ScalarFunction({}, LogicalType::DOUBLE, nullptr,
                   BindIEEEFloatingUnary<Log10Operator, IEEELog10Operator>),
    LogicalType::DOUBLE);
  function.SetFallible();
  function.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  return function;
}

//===--------------------------------------------------------------------===//
// log with base
//===--------------------------------------------------------------------===//
namespace {

struct IEEELogBaseOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA b, TB x) {
    if (b == 10) {
      return std::log10(x);
    }
    if (b == 2) {
      return std::log2(x);
    }
    const auto quotient = std::log(x) / std::log(b);
    const auto power = std::nearbyint(quotient);
    if (std::abs(quotient - power) < 1e-9) [[unlikely]] {
      if (std::pow(b, power) == x) {
        return power;
      }
    }
    return quotient;
  }
};

[[noreturn]] IRS_NO_INLINE void ThrowLogBaseError(double b, double x) {
  const auto argument = b > 0 && x <= 0 ? x : b;
  if (argument == 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DIVISION_BY_ZERO),
                    ERR_MSG("division by zero"));
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_ARGUMENT_FOR_LOG),
                  ERR_MSG("cannot take logarithm of ",
                          argument == 0 ? "zero" : "a negative number"));
}

struct LogBaseOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA b, TB x) {
    if (x <= 0 || b <= 0 || b == 1) {
      ThrowLogBaseError(b, x);
    }
    return IEEELogBaseOperator::Operation<TA, TB, TR>(b, x);
  }
};

}  // namespace

ScalarFunctionSet LogFun::GetFunctions() {
  ScalarFunctionSet funcs;
  auto log10 = NameXArgument(
    ScalarFunction({}, LogicalType::DOUBLE, nullptr,
                   BindIEEEFloatingUnary<Log10Operator, IEEELog10Operator>),
    LogicalType::DOUBLE);
  // single-argument log is base-10: non-decreasing. the two-arg log(base, x) is
  // only monotone in x for a fixed base, and decreasing for base < 1, so it is
  // left unannotated.
  log10.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  funcs.AddFunction(std::move(log10));
  ScalarFunction log_base(
    {}, LogicalType::DOUBLE, nullptr,
    BindIEEEFloatingBinary<LogBaseOperator, IEEELogBaseOperator>);
  log_base.GetSignature()
    .AddParameter("b", LogicalType::DOUBLE)
    .AddParameter("x", LogicalType::DOUBLE);
  funcs.AddFunction(log_base);
  funcs.SetFallible();
  return funcs;
}

//===--------------------------------------------------------------------===//
// log2
//===--------------------------------------------------------------------===//
namespace {

struct IEEELog2Operator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    return std::log2(input);
  }
};
using Log2Operator = PositiveInputWrapper<IEEELog2Operator>;

}  // namespace

ScalarFunction Log2Fun::GetFunction() {
  auto function = NameXArgument(
    ScalarFunction({}, LogicalType::DOUBLE, nullptr,
                   BindIEEEFloatingUnary<Log2Operator, IEEELog2Operator>),
    LogicalType::DOUBLE);
  function.SetFallible();
  function.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  return function;
}

//===--------------------------------------------------------------------===//
// pi
//===--------------------------------------------------------------------===//
static void PiFunction(DataChunk& args, ExpressionState& state,
                       Vector& result) {
  D_ASSERT(args.ColumnCount() == 0);
  Value pi_value = Value::DOUBLE(std::numbers::pi);
  result.Reference(pi_value, count_t(args.size()));
}

ScalarFunction PiFun::GetFunction() {
  return ScalarFunction({}, LogicalType::DOUBLE, PiFunction);
}

//===--------------------------------------------------------------------===//
// degrees
//===--------------------------------------------------------------------===//
namespace {

struct DegreesOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA left) {
    return left * (180 / std::numbers::pi);
  }
};

}  // namespace

ScalarFunction DegreesFun::GetFunction() {
  auto func = NameXArgument(
    ScalarFunction(
      {}, LogicalType::DOUBLE,
      ScalarFunction::UnaryFunction<double, double, DegreesOperator>),
    LogicalType::DOUBLE);
  func.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  return func;
}

//===--------------------------------------------------------------------===//
// radians
//===--------------------------------------------------------------------===//
namespace {

struct RadiansOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA left) {
    return left * (std::numbers::pi / 180);
  }
};

}  // namespace

ScalarFunction RadiansFun::GetFunction() {
  auto func = NameXArgument(
    ScalarFunction(
      {}, LogicalType::DOUBLE,
      ScalarFunction::UnaryFunction<double, double, RadiansOperator>),
    LogicalType::DOUBLE);
  func.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  return func;
}

//===--------------------------------------------------------------------===//
// isnan
//===--------------------------------------------------------------------===//
namespace {

struct IsNanOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    return Value::IsNan(input);
  }
};

static std::unique_ptr<BaseStatistics> PropagateIsNanStats(
  ClientContext&, FunctionStatisticsInput& input) {
  D_ASSERT(input.child_stats.size() == 1);
  auto& child_stats = input.child_stats[0];
  if (!NumericStats::HasMinMax(child_stats)) {
    return nullptr;
  }

  // NaN sorts above every other floating-point value, so a non-NaN maximum
  // proves there is no NaN.
  const auto max_is_nan = [&]() -> bool {
    switch (input.expr.GetChildren()[0]->GetReturnType().id()) {
      case LogicalTypeId::FLOAT:
        return Value::IsNan(NumericStats::GetMax<float>(child_stats));
      case LogicalTypeId::DOUBLE:
        return Value::IsNan(NumericStats::GetMax<double>(child_stats));
      default:
        throw InternalException(
          "Unsupported type for isnan statistics propagation");
    }
  }();
  if (max_is_nan) {
    return nullptr;
  }

  auto result = NumericStats::CreateEmpty(LogicalType::BOOLEAN);
  NumericStats::SetMin(result, false);
  NumericStats::SetMax(result, false);
  result.CopyValidity(child_stats);
  if (!child_stats.CanHaveNull()) {
    *input.expr_ptr =
      std::make_unique<BoundConstantExpression>(Value::BOOLEAN(false));
  }
  return result.ToUnique();
}

}  // namespace

ScalarFunctionSet IsNanFun::GetFunctions() {
  ScalarFunctionSet funcs;
  auto float_function = NameXArgument(
    ScalarFunction({}, LogicalType::BOOLEAN,
                   ScalarFunction::UnaryFunction<float, bool, IsNanOperator>),
    LogicalType::FLOAT);
  float_function.SetStatisticsCallback(PropagateIsNanStats);
  funcs.AddFunction(float_function);
  auto double_function = NameXArgument(
    ScalarFunction({}, LogicalType::BOOLEAN,
                   ScalarFunction::UnaryFunction<double, bool, IsNanOperator>),
    LogicalType::DOUBLE);
  double_function.SetStatisticsCallback(PropagateIsNanStats);
  funcs.AddFunction(double_function);
  return funcs;
}

//===--------------------------------------------------------------------===//
// signbit
//===--------------------------------------------------------------------===//
namespace {

struct SignBitOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    return std::signbit(input);
  }
};

}  // namespace

ScalarFunctionSet SignBitFun::GetFunctions() {
  ScalarFunctionSet funcs;
  funcs.AddFunction(NameXArgument(
    ScalarFunction({}, LogicalType::BOOLEAN,
                   ScalarFunction::UnaryFunction<float, bool, SignBitOperator>),
    LogicalType::FLOAT));
  funcs.AddFunction(NameXArgument(
    ScalarFunction(
      {}, LogicalType::BOOLEAN,
      ScalarFunction::UnaryFunction<double, bool, SignBitOperator>),
    LogicalType::DOUBLE));
  return funcs;
}

//===--------------------------------------------------------------------===//
// isinf
//===--------------------------------------------------------------------===//
namespace {

struct IsInfiniteOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    return !Value::IsNan(input) && !Value::IsFinite(input);
  }
};

template<>
bool IsInfiniteOperator::Operation(date_t input) {
  return !Value::IsFinite(input);
}

template<>
bool IsInfiniteOperator::Operation(timestamp_t input) {
  return !Value::IsFinite(input);
}

}  // namespace

ScalarFunctionSet IsInfiniteFun::GetFunctions() {
  ScalarFunctionSet funcs("isinf");
  funcs.AddFunction(NameXArgument(
    ScalarFunction(
      {}, LogicalType::BOOLEAN,
      ScalarFunction::UnaryFunction<float, bool, IsInfiniteOperator>),
    LogicalType::FLOAT));
  funcs.AddFunction(NameXArgument(
    ScalarFunction(
      {}, LogicalType::BOOLEAN,
      ScalarFunction::UnaryFunction<double, bool, IsInfiniteOperator>),
    LogicalType::DOUBLE));
  funcs.AddFunction(NameXArgument(
    ScalarFunction(
      {}, LogicalType::BOOLEAN,
      ScalarFunction::UnaryFunction<date_t, bool, IsInfiniteOperator>),
    LogicalType::DATE));
  funcs.AddFunction(NameXArgument(
    ScalarFunction(
      {}, LogicalType::BOOLEAN,
      ScalarFunction::UnaryFunction<timestamp_t, bool, IsInfiniteOperator>),
    LogicalType::TIMESTAMP));
  funcs.AddFunction(NameXArgument(
    ScalarFunction(
      {}, LogicalType::BOOLEAN,
      ScalarFunction::UnaryFunction<timestamp_t, bool, IsInfiniteOperator>),
    LogicalType::TIMESTAMP_TZ));
  return funcs;
}

//===--------------------------------------------------------------------===//
// isfinite
//===--------------------------------------------------------------------===//
namespace {

struct IsFiniteOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    return Value::IsFinite(input);
  }
};

}  // namespace

ScalarFunctionSet IsFiniteFun::GetFunctions() {
  ScalarFunctionSet funcs;
  funcs.AddFunction(NameXArgument(
    ScalarFunction(
      {}, LogicalType::BOOLEAN,
      ScalarFunction::UnaryFunction<float, bool, IsFiniteOperator>),
    LogicalType::FLOAT));
  funcs.AddFunction(NameXArgument(
    ScalarFunction(
      {}, LogicalType::BOOLEAN,
      ScalarFunction::UnaryFunction<double, bool, IsFiniteOperator>),
    LogicalType::DOUBLE));
  funcs.AddFunction(NameXArgument(
    ScalarFunction(
      {}, LogicalType::BOOLEAN,
      ScalarFunction::UnaryFunction<date_t, bool, IsFiniteOperator>),
    LogicalType::DATE));
  funcs.AddFunction(NameXArgument(
    ScalarFunction(
      {}, LogicalType::BOOLEAN,
      ScalarFunction::UnaryFunction<timestamp_t, bool, IsFiniteOperator>),
    LogicalType::TIMESTAMP));
  funcs.AddFunction(NameXArgument(
    ScalarFunction(
      {}, LogicalType::BOOLEAN,
      ScalarFunction::UnaryFunction<timestamp_t, bool, IsFiniteOperator>),
    LogicalType::TIMESTAMP_TZ));
  funcs.AddFunction(NameXArgument(
    ScalarFunction(
      {}, LogicalType::BOOLEAN,
      ScalarFunction::UnaryFunction<interval_t, bool, IsFiniteOperator>),
    LogicalType::INTERVAL));
  return funcs;
}

//===--------------------------------------------------------------------===//
// sin
//===--------------------------------------------------------------------===//
namespace {

template<typename OP>
struct NoInfiniteDoubleWrapper {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(INPUT_TYPE input) {
    if (!std::isfinite(input)) [[unlikely]] {
      if (std::isnan(input)) {
        return input;
      }
      throw OutOfRangeException("input is out of range");
    }
    return OP::template Operation<INPUT_TYPE, RESULT_TYPE>(input);
  }
};

struct SinOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    return std::sin(input);
  }
};

}  // namespace

ScalarFunction SinFun::GetFunction() {
  auto function = NameXArgument(
    ScalarFunction(
      {}, LogicalType::DOUBLE, nullptr,
      BindIEEEFloatingUnary<NoInfiniteDoubleWrapper<SinOperator>, SinOperator>),
    LogicalType::DOUBLE);
  function.SetFallible();
  return function;
}

//===--------------------------------------------------------------------===//
// cos
//===--------------------------------------------------------------------===//
namespace {

struct CosOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    return (double)std::cos(input);
  }
};

}  // namespace

ScalarFunction CosFun::GetFunction() {
  auto function = NameXArgument(
    ScalarFunction(
      {}, LogicalType::DOUBLE, nullptr,
      BindIEEEFloatingUnary<NoInfiniteDoubleWrapper<CosOperator>, CosOperator>),
    LogicalType::DOUBLE);
  function.SetFallible();
  return function;
}

//===--------------------------------------------------------------------===//
// tan
//===--------------------------------------------------------------------===//
namespace {

struct TanOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    return (double)std::tan(input);
  }
};

}  // namespace

ScalarFunction TanFun::GetFunction() {
  auto function = NameXArgument(
    ScalarFunction(
      {}, LogicalType::DOUBLE, nullptr,
      BindIEEEFloatingUnary<NoInfiniteDoubleWrapper<TanOperator>, TanOperator>),
    LogicalType::DOUBLE);
  function.SetFallible();
  return function;
}

//===--------------------------------------------------------------------===//
// asin
//===--------------------------------------------------------------------===//
namespace {

struct ASinOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    if (input < -1 || input > 1) {
      throw OutOfRangeException("input is out of range");
    }
    return (double)std::asin(input);
  }
};

struct IEEEASinOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    return (double)std::asin(input);
  }
};

}  // namespace

ScalarFunction AsinFun::GetFunction() {
  auto function = NameXArgument(
    ScalarFunction({}, LogicalType::DOUBLE, nullptr,
                   BindIEEEFloatingUnary<ASinOperator, IEEEASinOperator>),
    LogicalType::DOUBLE);
  function.SetFallible();
  return function;
}

//===--------------------------------------------------------------------===//
// atan
//===--------------------------------------------------------------------===//
namespace {

struct ATanOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    return (double)std::atan(input);
  }
};

}  // namespace

ScalarFunction AtanFun::GetFunction() {
  auto function = NameXArgument(
    ScalarFunction({}, LogicalType::DOUBLE,
                   ScalarFunction::UnaryFunction<double, double, ATanOperator>),
    LogicalType::DOUBLE);
  function.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  return function;
}

//===--------------------------------------------------------------------===//
// atan2
//===--------------------------------------------------------------------===//
namespace {

struct ATan2 {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    return (double)std::atan2(left, right);
  }
};

}  // namespace

ScalarFunction Atan2Fun::GetFunction() {
  ScalarFunction function(
    {}, LogicalType::DOUBLE,
    ScalarFunction::BinaryFunction<double, double, double, ATan2>);
  function.GetSignature()
    .AddParameter("y", LogicalType::DOUBLE)
    .AddParameter("x", LogicalType::DOUBLE);
  return function;
}

//===--------------------------------------------------------------------===//
// acos
//===--------------------------------------------------------------------===//
namespace {

struct ACos {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    if (input < -1 || input > 1) {
      throw OutOfRangeException("input is out of range");
    }
    return (double)std::acos(input);
  }
};

struct IEEEACos {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    return (double)std::acos(input);
  }
};

}  // namespace

ScalarFunction AcosFun::GetFunction() {
  auto function =
    NameXArgument(ScalarFunction({}, LogicalType::DOUBLE, nullptr,
                                 BindIEEEFloatingUnary<ACos, IEEEACos>),
                  LogicalType::DOUBLE);
  function.SetFallible();
  return function;
}

//===--------------------------------------------------------------------===//
// cosh
//===--------------------------------------------------------------------===//
namespace {

struct CoshOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    return (double)std::cosh(input);
  }
};

}  // namespace

ScalarFunction CoshFun::GetFunction() {
  return NameXArgument(
    ScalarFunction({}, LogicalType::DOUBLE,
                   ScalarFunction::UnaryFunction<double, double, CoshOperator>),
    LogicalType::DOUBLE);
}

//===--------------------------------------------------------------------===//
// acosh
//===--------------------------------------------------------------------===//
namespace {

struct AcoshOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    if (input < 1) {
      throw OutOfRangeException("input is out of range");
    }
    return (double)std::acosh(input);
  }
};

struct IEEEAcoshOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    return (double)std::acosh(input);
  }
};

}  // namespace

ScalarFunction AcoshFun::GetFunction() {
  auto function = NameXArgument(
    ScalarFunction({}, LogicalType::DOUBLE, nullptr,
                   BindIEEEFloatingUnary<AcoshOperator, IEEEAcoshOperator>),
    LogicalType::DOUBLE);
  function.SetFallible();
  return function;
}

//===--------------------------------------------------------------------===//
// sinh
//===--------------------------------------------------------------------===//
namespace {

struct SinhOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    return (double)std::sinh(input);
  }
};

}  // namespace

ScalarFunction SinhFun::GetFunction() {
  auto function = NameXArgument(
    ScalarFunction({}, LogicalType::DOUBLE,
                   ScalarFunction::UnaryFunction<double, double, SinhOperator>),
    LogicalType::DOUBLE);
  function.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  return function;
}

//===--------------------------------------------------------------------===//
// asinh
//===--------------------------------------------------------------------===//
namespace {

struct AsinhOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    return (double)std::asinh(input);
  }
};

}  // namespace

ScalarFunction AsinhFun::GetFunction() {
  auto function = NameXArgument(
    ScalarFunction(
      {}, LogicalType::DOUBLE,
      ScalarFunction::UnaryFunction<double, double, AsinhOperator>),
    LogicalType::DOUBLE);
  function.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  return function;
}

//===--------------------------------------------------------------------===//
// tanh
//===--------------------------------------------------------------------===//
namespace {

struct TanhOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    return (double)std::tanh(input);
  }
};

}  // namespace

ScalarFunction TanhFun::GetFunction() {
  auto function = NameXArgument(
    ScalarFunction({}, LogicalType::DOUBLE,
                   ScalarFunction::UnaryFunction<double, double, TanhOperator>),
    LogicalType::DOUBLE);
  function.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  return function;
}

//===--------------------------------------------------------------------===//
// atanh
//===--------------------------------------------------------------------===//
namespace {

struct AtanhOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    if (input < -1 || input > 1) {
      throw OutOfRangeException("input is out of range");
    }
    if (input == 1) {
      return INFINITY;
    }
    if (input == -1) {
      return -INFINITY;
    }
    return (double)std::atanh(input);
  }
};

struct IEEEAtanhOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    return (double)std::atanh(input);
  }
};

}  // namespace

ScalarFunction AtanhFun::GetFunction() {
  auto function = NameXArgument(
    ScalarFunction({}, LogicalType::DOUBLE, nullptr,
                   BindIEEEFloatingUnary<AtanhOperator, IEEEAtanhOperator>),
    LogicalType::DOUBLE);
  function.SetFallible();
  return function;
}

//===--------------------------------------------------------------------===//
// cot
//===--------------------------------------------------------------------===//
namespace {

struct CotOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    return 1.0 / (double)std::tan(input);
  }
};

}  // namespace
ScalarFunction CotFun::GetFunction() {
  auto function = NameXArgument(
    ScalarFunction(
      {}, LogicalType::DOUBLE, nullptr,
      BindIEEEFloatingUnary<NoInfiniteDoubleWrapper<CotOperator>, CotOperator>),
    LogicalType::DOUBLE);
  function.SetFallible();
  return function;
}

//===--------------------------------------------------------------------===//
// gamma
//===--------------------------------------------------------------------===//
namespace {

IRS_NO_INLINE double CheckedGamma(double input) {
  const double result = std::tgamma(input);
  if (result != 0 && std::isfinite(result)) {
    return result;
  }
  if (result == 0) {
    throw OutOfRangeException("value out of range: underflow");
  }
  if (!std::isnan(input) && input != std::numeric_limits<double>::infinity()) {
    throw OutOfRangeException("value out of range: overflow");
  }
  return result;
}

struct GammaOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    if (input > 1e-300 && input < 171) [[likely]] {
      return std::tgamma(input);
    }
    return CheckedGamma(input);
  }
};

struct IEEEGammaOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    return std::tgamma(input);
  }
};

}  // namespace

ScalarFunction GammaFun::GetFunction() {
  auto func = NameXArgument(
    ScalarFunction({}, LogicalType::DOUBLE, nullptr,
                   BindIEEEFloatingUnary<GammaOperator, IEEEGammaOperator>),
    LogicalType::DOUBLE);
  func.SetFallible();
  return func;
}

//===--------------------------------------------------------------------===//
// gamma
//===--------------------------------------------------------------------===//
namespace {

IRS_NO_INLINE double CheckedLogGamma(double input) {
  const double result = std::lgamma(input);
  if (std::isinf(result) && std::isfinite(input)) {
    throw OutOfRangeException("value out of range: overflow");
  }
  return result;
}

struct LogGammaOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    if (input > 0 && input < 1e300) [[likely]] {
      return std::lgamma(input);
    }
    return CheckedLogGamma(input);
  }
};

struct IEEELogGammaOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    return std::lgamma(input);
  }
};

}  // namespace

ScalarFunction LogGammaFun::GetFunction() {
  auto function = NameXArgument(
    ScalarFunction(
      {}, LogicalType::DOUBLE, nullptr,
      BindIEEEFloatingUnary<LogGammaOperator, IEEELogGammaOperator>),
    LogicalType::DOUBLE);
  function.SetFallible();
  return function;
}

//===--------------------------------------------------------------------===//
// factorial(), !
//===--------------------------------------------------------------------===//
namespace {

struct FactorialOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA left) {
    if (left < 0) {
      throw OutOfRangeException("factorial of a negative number is undefined");
    }
    TR ret = 1;
    for (TA i = 2; i <= left; i++) {
      if (!TryMultiplyOperator::Operation(ret, TR(i), ret)) {
        throw OutOfRangeException("Value out of range");
      }
    }
    return ret;
  }
};

}  // namespace

ScalarFunction FactorialOperatorFun::GetFunction() {
  auto function = NameXArgument(
    ScalarFunction(
      {}, LogicalType::HUGEINT,
      ScalarFunction::UnaryFunction<int64_t, hugeint_t, FactorialOperator>),
    LogicalType::BIGINT);
  function.SetFallible();
  return function;
}

//===--------------------------------------------------------------------===//
// even
//===--------------------------------------------------------------------===//
namespace {

struct EvenOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA left) {
    double value;
    if (left >= 0) {
      value = std::ceil(left);
    } else {
      value = std::ceil(-left);
      value = -value;
    }
    if (std::floor(value / 2) * 2 != value) {
      if (left >= 0) {
        return value += 1;
      }
      return value -= 1;
    }
    return value;
  }
};

}  // namespace

ScalarFunction EvenFun::GetFunction() {
  return NameXArgument(
    ScalarFunction({}, LogicalType::DOUBLE,
                   ScalarFunction::UnaryFunction<double, double, EvenOperator>),
    LogicalType::DOUBLE);
}

//===--------------------------------------------------------------------===//
// gcd
//===--------------------------------------------------------------------===//

namespace {

[[noreturn]] IRS_NO_INLINE void ThrowOutOfRange(std::string_view type) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                  ERR_MSG(type, " out of range"));
}

template<typename TA>
TA FromMagnitude(uint64_t magnitude) {
  if (magnitude > static_cast<uint64_t>(NumericLimits<TA>::Maximum()))
    [[unlikely]] {
    ThrowOutOfRange(std::is_same_v<TA, int32_t> ? "integer" : "bigint");
  }
  return static_cast<TA>(magnitude);
}

template<typename TA>
TA GreatestCommonDivisor(TA left, TA right) {
  return FromMagnitude<TA>(
    std::gcd(NumberText::Magnitude(left), NumberText::Magnitude(right)));
}

struct GreatestCommonDivisorOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    return GreatestCommonDivisor(left, right);
  }
};

}  // namespace

ScalarFunctionSet GreatestCommonDivisorFun::GetFunctions() {
  ScalarFunctionSet funcs;
  ScalarFunction integer_fun(
    {}, LogicalType::INTEGER,
    ScalarFunction::BinaryFunction<int32_t, int32_t, int32_t,
                                   GreatestCommonDivisorOperator>);
  integer_fun.GetSignature()
    .AddParameter("x", LogicalType::INTEGER)
    .AddParameter("y", LogicalType::INTEGER);
  funcs.AddFunction(integer_fun);
  ScalarFunction bigint_fun(
    {}, LogicalType::BIGINT,
    ScalarFunction::BinaryFunction<int64_t, int64_t, int64_t,
                                   GreatestCommonDivisorOperator>);
  bigint_fun.GetSignature()
    .AddParameter("x", LogicalType::BIGINT)
    .AddParameter("y", LogicalType::BIGINT);
  funcs.AddFunction(bigint_fun);
  ScalarFunction hugeint_fun(
    {}, LogicalType::HUGEINT,
    ScalarFunction::BinaryFunction<hugeint_t, hugeint_t, hugeint_t,
                                   GreatestCommonDivisorOperator>);
  hugeint_fun.GetSignature()
    .AddParameter("x", LogicalType::HUGEINT)
    .AddParameter("y", LogicalType::HUGEINT);
  funcs.AddFunction(hugeint_fun);
  // negating the minimum value overflows, so the failure must be reportable
  funcs.SetFallible();
  return funcs;
}

//===--------------------------------------------------------------------===//
// lcm
//===--------------------------------------------------------------------===//
namespace {

struct LeastCommonMultipleOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    if (left == 0 || right == 0) {
      return 0;
    }
    if constexpr (std::is_same_v<TA, hugeint_t>) {
      TR result;
      if (!TryMultiplyOperator::Operation<TA, TB, TR>(
            left, right / GreatestCommonDivisor(left, right), result)) {
        throw OutOfRangeException("lcm value is out of range");
      }
      return TryAbsOperator::Operation<TR, TR>(result);
    } else {
      const auto a = NumberText::Magnitude(left);
      const auto b = NumberText::Magnitude(right);
      uint64_t result;
      return FromMagnitude<TR>(
        __builtin_mul_overflow(a / std::gcd(a, b), b, &result) ? UINT64_MAX
                                                               : result);
    }
  }
};

}  // namespace

ScalarFunctionSet LeastCommonMultipleFun::GetFunctions() {
  ScalarFunctionSet funcs;

  ScalarFunction integer_fun(
    {}, LogicalType::INTEGER,
    ScalarFunction::BinaryFunction<int32_t, int32_t, int32_t,
                                   LeastCommonMultipleOperator>);
  integer_fun.GetSignature()
    .AddParameter("x", LogicalType::INTEGER)
    .AddParameter("y", LogicalType::INTEGER);
  funcs.AddFunction(integer_fun);
  ScalarFunction bigint_fun(
    {}, LogicalType::BIGINT,
    ScalarFunction::BinaryFunction<int64_t, int64_t, int64_t,
                                   LeastCommonMultipleOperator>);
  bigint_fun.GetSignature()
    .AddParameter("x", LogicalType::BIGINT)
    .AddParameter("y", LogicalType::BIGINT);
  funcs.AddFunction(bigint_fun);
  ScalarFunction hugeint_fun(
    {}, LogicalType::HUGEINT,
    ScalarFunction::BinaryFunction<hugeint_t, hugeint_t, hugeint_t,
                                   LeastCommonMultipleOperator>);
  hugeint_fun.GetSignature()
    .AddParameter("x", LogicalType::HUGEINT)
    .AddParameter("y", LogicalType::HUGEINT);
  funcs.AddFunction(hugeint_fun);
  funcs.SetFallible();
  return funcs;
}

//===--------------------------------------------------------------------===//
// binom(), C()
//===--------------------------------------------------------------------===//
namespace {

struct BinomOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    if (left < 0 || right < 0) {
      throw OutOfRangeException("binom with negative input is undefined");
    }
    if (left < right) {
      return 0;
    }
    TR ret = 1;
    TA n = left;
    TA k = std::min(right, left - right);
    for (TA i = 1; i <= k; i++) {
      TR numerator = TR(n - k + i);
      TR denominator = TR(i);

      auto divisor = GreatestCommonDivisor(numerator, denominator);
      numerator /= divisor;
      denominator /= divisor;

      divisor = GreatestCommonDivisor(ret, denominator);
      ret /= divisor;
      denominator /= divisor;

      // After canceling common factors, the denominator should equal 1.
      D_ASSERT(denominator == 1);

      if (!TryMultiplyOperator::Operation(ret, numerator, ret)) {
        throw OutOfRangeException("Value out of range");
      }
    }
    return ret;
  }
};

}  // namespace

ScalarFunction BinomFun::GetFunction() {
  ScalarFunction function(
    {}, LogicalType::HUGEINT,
    ScalarFunction::BinaryFunction<int32_t, int32_t, hugeint_t, BinomOperator>);
  function.GetSignature()
    .AddParameter("n", LogicalType::INTEGER)
    .AddParameter("k", LogicalType::INTEGER);
  function.SetFallible();
  return function;
}

}  // namespace duckdb
