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
#include <limits>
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
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/powers_of_ten.hpp"
#include "iresearch/types/text/number.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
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
    // a NaN outside of the domain is greater than every value inside
    bound_function.DropArgProperties();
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

template<typename T, typename OP>
static ScalarFunction NameXYFunction() {
  const auto type = PrimitiveToLogicalType<T>();
  ScalarFunction function({}, type,
                          ScalarFunction::BinaryFunction<T, T, T, OP>);
  function.GetSignature().AddParameter("x", type).AddParameter("y", type);
  return function;
}

template<typename OP, typename... TYPES>
static void AddPredicates(ScalarFunctionSet& functions) {
  (functions.AddFunction(NameXArgument(
     ScalarFunction({}, LogicalType::BOOLEAN,
                    ScalarFunction::UnaryFunction<TYPES, bool, OP>),
     PrimitiveToLogicalType<TYPES>())),
   ...);
}

template<auto F>
struct MathOperator {
  template<typename TA, typename TR>
  static TR Operation(TA input) {
    return F(input);
  }
};

template<typename OP>
static ScalarFunction MathFunction() {
  return NameXArgument(
    ScalarFunction({}, LogicalType::DOUBLE,
                   ScalarFunction::UnaryFunction<double, double, OP>),
    LogicalType::DOUBLE);
}

template<typename ERROR_OP, typename IEEE_OP>
static ScalarFunction CheckedMathFunction() {
  auto function =
    NameXArgument(ScalarFunction({}, LogicalType::DOUBLE, nullptr,
                                 BindIEEEFloatingUnary<ERROR_OP, IEEE_OP>),
                  LogicalType::DOUBLE);
  function.SetFallible();
  return function;
}

static ScalarFunction NonDecreasing(ScalarFunction function) {
  function.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  return function;
}

//===--------------------------------------------------------------------===//
// nextafter
//===--------------------------------------------------------------------===//

namespace {

struct NextAfterOperator {
  template<typename TA, typename TB, typename TR>
  static TR Operation(TA base, TB approximate_to) {
    return std::nextafter(base, approximate_to);
  }
};

}  // namespace

ScalarFunctionSet NextAfterFun::GetFunctions() {
  ScalarFunctionSet functions;
  functions.AddFunction(NameXYFunction<double, NextAfterOperator>());
  functions.AddFunction(NameXYFunction<float, NextAfterOperator>());
  return functions;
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
  return irs::Resolve<DecimalTypes::With<int8_t, float, double>>(
    input.expr.GetReturnType().InternalType(),
    [&]<typename T> { return PropagateAbsStats<T>(input); });
}

template<typename OP>
static std::unique_ptr<FunctionData> DecimalUnaryOpBind(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  auto decimal_type = arguments[0]->GetReturnType();
  bound_function.SetFunctionCallback(
    ScalarFunction::GetScalarUnaryFunction<OP>(decimal_type));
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
  static TR Operation(TA input) {
    return static_cast<TR>(std::popcount(std::make_unsigned_t<TA>(input)));
  }
};

struct HugeIntBitCntOperator {
  template<typename TA, typename TR>
  static TR Operation(TA input) {
    return static_cast<TR>(std::popcount(static_cast<uint64_t>(input.upper)) +
                           std::popcount(input.lower));
  }
};

struct BitStringBitCntOperator {
  template<typename TA, typename TR>
  static TR Operation(TA input) {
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
    return static_cast<TR>((input > TA(0)) - (input < TA(0)));
  }
};

// Returns whether we could safely produce output bounds.
template<typename T>
bool SignStatsBounds(const BaseStatistics& input_stats, int8_t& min_sign,
                     int8_t& max_sign) {
  auto min = NumericStats::GetMin<T>(input_stats);
  auto max = NumericStats::GetMax<T>(input_stats);
  if constexpr (std::is_floating_point_v<T>) {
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
  const bool success = irs::Resolve<NumericTypes>(
    input.expr.GetChildren()[0]->GetReturnType().InternalType(),
    [&]<typename T> {
      return SignStatsBounds<T>(input_stats, min_sign, max_sign);
    });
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
// ceil, floor, trunc, round, round_even
//===--------------------------------------------------------------------===//
namespace {

struct CeilOperator {
  template<typename TA, typename TR>
  static TR Operation(TA input) {
    return std::ceil(input);
  }

  template<typename T>
  static T Unscale(T input, T power_of_ten, T) {
    return UnsafeNumericCast<T>(input <= 0 ? input / power_of_ten
                                           : (input - 1) / power_of_ten + 1);
  }
};

struct FloorOperator {
  template<typename TA, typename TR>
  static TR Operation(TA input) {
    return std::floor(input);
  }

  template<typename T>
  static T Unscale(T input, T power_of_ten, T) {
    return UnsafeNumericCast<T>(input < 0 ? (input + 1) / power_of_ten - 1
                                          : input / power_of_ten);
  }
};

struct TruncOperator {
  template<typename TA, typename TR>
  static TR Operation(TA input) {
    return std::trunc(input);
  }

  template<typename T>
  static T Unscale(T input, T power_of_ten, T) {
    return UnsafeNumericCast<T>(input / power_of_ten);
  }
};

struct RoundOperator {
  template<typename TA, typename TR>
  static TR Operation(TA input) {
    return std::round(input);
  }

  template<typename T>
  static T Unscale(T input, T power_of_ten, T half) {
    return UnsafeNumericCast<T>((input < 0 ? input - half : input + half) /
                                power_of_ten);
  }
};

template<typename T, typename OP>
void UnscaleDecimal(DataChunk& input, ExpressionState& state, Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  const auto scale =
    DecimalType::GetScale(func_expr.GetChildren()[0]->GetReturnType());
  const auto power_of_ten = kPowersOfTen<T>[scale];
  const auto half = kHalfPowersOfTen<T>[scale];
  UnaryExecutor::Execute<T, T>(input.data[0], result, [&](T value) {
    return OP::Unscale(value, power_of_ten, half);
  });
}

template<typename OP>
std::unique_ptr<FunctionData> BindUnscaleDecimal(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& decimal_type = input.GetArguments()[0]->GetReturnType();
  if (DecimalType::GetScale(decimal_type) == 0) {
    bound_function.SetFunctionCallback(ScalarFunction::NopFunction);
  } else {
    irs::Resolve<DecimalTypes>(decimal_type.InternalType(), [&]<typename T> {
      bound_function.SetFunctionCallback(UnscaleDecimal<T, OP>);
    });
  }
  bound_function.GetArguments()[0] = decimal_type;
  bound_function.SetReturnType(
    LogicalType::DECIMAL(DecimalType::GetWidth(decimal_type), 0));
  return nullptr;
}

template<typename OP>
ScalarFunction WholeNumberFunction(const LogicalType& type) {
  scalar_function_t callback = nullptr;
  bind_scalar_function_t bind = nullptr;
  if (type.id() == LogicalTypeId::DECIMAL) {
    bind = BindUnscaleDecimal<OP>;
  } else if (type.IsIntegral()) {
    callback = ScalarFunction::NopFunction;
  } else {
    callback = irs::Resolve<PhysicalTypeAxis<float, double>>(
      type.InternalType(), [&]<typename T> {
        return scalar_function_t{ScalarFunction::UnaryFunction<T, T, OP>};
      });
  }
  return NameXArgument(ScalarFunction({}, type, callback, bind), type);
}

template<typename OP>
ScalarFunctionSet WholeNumberFunctions() {
  ScalarFunctionSet functions;
  for (const LogicalType type :
       {LogicalType::FLOAT, LogicalType::DOUBLE, LogicalTypeId::DECIMAL}) {
    functions.AddFunction(WholeNumberFunction<OP>(type));
  }
  functions.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  return functions;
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
      const double value = kPowersOfTen<double>[i];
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
  static constexpr bool CAN_CARRY = false;

  static double Nearest(double value) { return std::trunc(value); }
  static double NearestProduct(double size, const DecimalPower& power) {
    return std::trunc(size * power.value);
  }
  static double NearestQuotient(double size, const DecimalPower& power) {
    const double whole = std::trunc(power.Divide(size));
    return whole - (std::fma(-whole, power.value, size) < 0 ? 1.0 : 0.0);
  }
};

struct RoundHalfAwayFromZero {
  static constexpr const char* Name = "ROUND";
  static constexpr bool CAN_CARRY = true;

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
  static constexpr bool CAN_CARRY = true;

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
    return (quotient & T{1}) != 0;
  }
};

[[noreturn]] IRS_NO_INLINE void ThrowRoundOverflow(std::string_view function,
                                                   std::string_view type) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                  ERR_MSG("Overflow in ", function, " of ", type));
}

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

template<typename T, typename ROUND_POLICY>
inline T RoundDivide(T input, T power_of_ten, T half) {
  if constexpr (!ROUND_POLICY::CAN_CARRY) {
    return UnsafeNumericCast<T>(input / power_of_ten);
  } else {
    // power_of_ten is ten raised to the digits being dropped and is at least
    // ten because the binder replaces round with ScalarFunction::NopFunction if
    // the round would not drop digits
    D_ASSERT(power_of_ten >= 10);
    T quotient;
    T remainder;
    if constexpr (std::is_same_v<T, hugeint_t>) {
      // hugeint division and modulo both run a full DivMod and discard half of
      // the result
      quotient = hugeint_t::DivMod(input, power_of_ten, remainder);
    } else {
      quotient = UnsafeNumericCast<T>(input / power_of_ten);
      remainder = UnsafeNumericCast<T>(input % power_of_ten);
    }
    if (remainder < 0) {
      remainder = UnsafeNumericCast<T>(-remainder);
    }
    if (remainder > half ||
        (remainder == half && ROUND_POLICY::RoundsAway(quotient))) {
      quotient = UnsafeNumericCast<T>(input < 0 ? quotient - 1 : quotient + 1);
    }
    return quotient;
  }
}

template<typename T, typename ROUND_POLICY>
void RoundDecimalToNegativePrecision(DataChunk& input, ExpressionState& state,
                                     Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& info = downCast<RoundPrecisionFunctionData>(*func_expr.BindInfo());
  auto source_scale =
    DecimalType::GetScale(func_expr.GetChildren()[0]->GetReturnType());
  if (info.target_scale < -int32_t(info.source_width - source_scale)) {
    UnaryExecutor::Execute<T, T>(input.data[0], result, [](T) { return T{0}; });
    return;
  }
  const auto dropped_digits = -info.target_scale + source_scale;
  const auto divide_power_of_ten = kPowersOfTen<T>[dropped_digits];
  const auto half = kHalfPowersOfTen<T>[dropped_digits];
  const auto multiply_power_of_ten = kPowersOfTen<T>[-info.target_scale];
  [[maybe_unused]] const bool check_overflow = info.check_overflow;

  UnaryExecutor::Execute<T, T>(input.data[0], result, [&](T input) {
    auto rounded = UnsafeNumericCast<T>(
      RoundDivide<T, ROUND_POLICY>(input, divide_power_of_ten, half) *
      multiply_power_of_ten);
    if constexpr (ROUND_POLICY::CAN_CARRY && std::is_same_v<T, hugeint_t>) {
      if (check_overflow && !Decimal::FitsInt128Width(rounded)) {
        ThrowRoundOverflow(ROUND_POLICY::Name, "DECIMAL(38)");
      }
    }
    return rounded;
  });
}

template<typename T, typename ROUND_POLICY>
void RoundDecimalToPositivePrecision(DataChunk& input, ExpressionState& state,
                                     Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& info = downCast<RoundPrecisionFunctionData>(*func_expr.BindInfo());
  auto source_scale =
    DecimalType::GetScale(func_expr.GetChildren()[0]->GetReturnType());
  const auto dropped_digits = source_scale - info.target_scale;
  const auto power_of_ten = kPowersOfTen<T>[dropped_digits];
  const auto half = kHalfPowersOfTen<T>[dropped_digits];
  UnaryExecutor::Execute<T, T>(input.data[0], result, [&](T input) {
    return RoundDivide<T, ROUND_POLICY>(input, power_of_ten, half);
  });
}

template<typename ROUND_POLICY>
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
    if (ROUND_POLICY::CAN_CARRY && scale == 0 &&
        round_value >= -int32_t(width)) {
      if (result_width < Decimal::MAX_WIDTH_DECIMAL) {
        result_width++;
      } else {
        check_overflow = true;
      }
    }
    auto result_type = LogicalType::DECIMAL(result_width, target_scale);
    irs::Resolve<DecimalTypes>(result_type.InternalType(), [&]<typename T> {
      bound_function.SetFunctionCallback(
        RoundDecimalToNegativePrecision<T, ROUND_POLICY>);
    });
    if (result_type.InternalType() != decimal_type.InternalType()) {
      argument_type = LogicalType::DECIMAL(result_width, scale);
    }
  } else {
    if (round_value >= (int32_t)scale) {
      bound_function.SetFunctionCallback(ScalarFunction::NopFunction);
      target_scale = scale;
      const auto digits = width - scale;
      if (round_value <= Decimal::MAX_WIDTH_INT64 &&
          digits + round_value <= Decimal::MAX_WIDTH_DECIMAL) {
        target_scale = UnsafeNumericCast<uint8_t>(round_value);
        result_width = UnsafeNumericCast<uint8_t>(digits + round_value);
        argument_type = LogicalType::DECIMAL(result_width, target_scale);
      }
    } else {
      target_scale = NumericCast<uint8_t>(round_value);
      irs::Resolve<DecimalTypes>(decimal_type.InternalType(), [&]<typename T> {
        bound_function.SetFunctionCallback(
          RoundDecimalToPositivePrecision<T, ROUND_POLICY>);
      });
    }
  }
  bound_function.GetArguments()[0] = std::move(argument_type);
  bound_function.SetReturnType(
    LogicalType::DECIMAL(result_width, target_scale));
  return std::make_unique<RoundPrecisionFunctionData>(round_value, width,
                                                      check_overflow);
}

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

struct TruncIntegerOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA input, TB precision) {
    if (precision >= 0) {
      return input;
    }
    if (precision <= -std::ssize(kPowersOfTen<TA>)) {
      return 0;
    }
    return static_cast<TR>(input - input % kPowersOfTen<TA>[-precision]);
  }
};

template<typename ROUND_POLICY>
struct RoundIntegerOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA input, TB precision) {
    using Wide =
      std::conditional_t<(sizeof(TA) < sizeof(int64_t)), int64_t, hugeint_t>;
    if (precision >= 0) {
      return input;
    }
    if (precision <= -std::ssize(kPowersOfTen<Wide>)) {
      return 0;
    }
    const auto power_of_ten = kPowersOfTen<Wide>[-precision];
    Wide rounded;
    TR result;
    if (!TryMultiplyOperator::Operation(
          RoundDivide<Wide, ROUND_POLICY>(Wide(input), power_of_ten,
                                          kHalfPowersOfTen<Wide>[-precision]),
          power_of_ten, rounded) ||
        !TryCast::Operation(rounded, result)) {
      ThrowRoundOverflow(ROUND_POLICY::Name, "integer");
    }
    return result;
  }
};

template<typename ROUND_POLICY>
using RoundedTypes =
  std::conditional_t<ROUND_POLICY::CAN_CARRY,
                     DecimalTypes::With<int8_t, float, double>, NumericTypes>;

template<typename ROUND_POLICY>
ScalarFunction PrecisionFunction(const LogicalType& type) {
  scalar_function_t callback = nullptr;
  bind_scalar_function_t bind = nullptr;
  if (type.id() == LogicalTypeId::DECIMAL) {
    bind = BindDecimalRoundPrecision<ROUND_POLICY>;
  } else {
    callback = irs::Resolve<RoundedTypes<ROUND_POLICY>>(
      type.InternalType(), [&]<typename T> -> scalar_function_t {
        if constexpr (std::is_floating_point_v<T>) {
          return RoundPrecisionFunction<T, ROUND_POLICY>;
        } else {
          using OP = std::conditional_t<ROUND_POLICY::CAN_CARRY,
                                        RoundIntegerOperator<ROUND_POLICY>,
                                        TruncIntegerOperator>;
          return ScalarFunction::BinaryFunction<T, int32_t, T, OP>;
        }
      });
  }
  auto function =
    NameXPrecisionArguments(ScalarFunction({}, type, callback, bind), type);
  if (ROUND_POLICY::CAN_CARRY && !type.IsFloating()) {
    function.SetFallible();
  }
  return function;
}

template<typename ROUND_POLICY, typename OP = void>
ScalarFunctionSet RoundingFunctions() {
  ScalarFunctionSet functions;
  for (const auto& type : LogicalType::Numeric()) {
    const bool is_decimal = type.id() == LogicalTypeId::DECIMAL;
    if (!is_decimal &&
        !RoundedTypes<ROUND_POLICY>::Contains(type.InternalType())) {
      continue;
    }
    if constexpr (!std::is_void_v<OP>) {
      auto function = WholeNumberFunction<OP>(type);
      if (ROUND_POLICY::CAN_CARRY && is_decimal) {
        function.SetFallible();
      }
      functions.AddFunction(std::move(function));
    }
    functions.AddFunction(PrecisionFunction<ROUND_POLICY>(type));
  }
  functions.SetUnaryArgProperties(ArgProperties().NonDecreasing());
  return functions;
}

}  // namespace

ScalarFunctionSet CeilFun::GetFunctions() {
  return WholeNumberFunctions<CeilOperator>();
}

ScalarFunctionSet FloorFun::GetFunctions() {
  return WholeNumberFunctions<FloorOperator>();
}

ScalarFunctionSet TruncFun::GetFunctions() {
  return RoundingFunctions<RoundTowardZero, TruncOperator>();
}

ScalarFunctionSet RoundFun::GetFunctions() {
  return RoundingFunctions<RoundHalfAwayFromZero, RoundOperator>();
}

ScalarFunctionSet RoundEvenFun::GetFunctions() {
  return RoundingFunctions<RoundHalfToEven>();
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
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                        ERR_MSG("value out of range: underflow"));
      }
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                      ERR_MSG("value out of range: overflow"));
    }
    return result;
  }
};

using IEEEExpOperator =
  MathOperator<[](double input) { return std::exp(input); }>;

}  // namespace

ScalarFunction ExpFun::GetFunction() {
  return CheckedMathFunction<ExpOperator, IEEEExpOperator>();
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
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                          ERR_MSG("value out of range: underflow"));
        }
      } else {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                        ERR_MSG("value out of range: overflow"));
      }
    }
    return result;
  }
};

struct IEEEPowOperator {
  template<typename TA, typename TB, typename TR>
  static TR Operation(TA base, TB exponent) {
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

using IEEESqrtOperator =
  MathOperator<[](double input) { return std::sqrt(input); }>;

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

double RoughCubeRoot(double x) {
  constexpr uint32_t kTwoThirdsOfTheBias = 715094000;
  const auto high = static_cast<uint32_t>(std::bit_cast<uint64_t>(x) >> 32);
  return std::bit_cast<double>(
    static_cast<uint64_t>(high / 3 + kTwoThirdsOfTheBias) << 32);
}

double InverseCubeRootNearOne(double x) {
  return 1.872832129662107 +
         x * (-1.8726451049980797 +
              x * (1.6031669229310235 +
                   x * (-0.7463968388343367 + x * 0.14304288164928303)));
}

double CubeRootOfPositive(double x) {
  const double inverse = 1 / x;
  double y = RoughCubeRoot(x);
  y *= InverseCubeRootNearOne(y * y * y * inverse);
  const double square = y * y;
  const double cube = square * y;
  const double excess =
    (cube - x) + std::fma(square, y, -cube) + std::fma(y, y, -square) * y;
  const double error = excess * inverse;
  return y + y * error * (error * (2.0 / 9) - 1.0 / 3);
}

double CubeRoot(double x) {
  constexpr double kSmall = 0x1p-700;
  constexpr double kLarge = 0x1p700;
  const double size = std::fabs(x);
  const double up = size < kSmall ? 0x1p300 : size > kLarge ? 0x1p-300 : 1;
  const double down = size < kSmall ? 0x1p-100 : size > kLarge ? 0x1p100 : 1;
  const double root = CubeRootOfPositive(size * up) * down;
  return size > 0 && size <= std::numeric_limits<double>::max()
           ? std::copysign(root, x)
           : x;
}

using CbrtOperator = MathOperator<CubeRoot>;
using LnOperator = MathOperator<[](double input) { return std::log(input); }>;
using Log2Operator =
  MathOperator<[](double input) { return std::log2(input); }>;
using Log10Operator =
  MathOperator<[](double input) { return std::log10(input); }>;

}  // namespace

ScalarFunction SqrtFun::GetFunction() {
  return NonDecreasing(CheckedMathFunction<SqrtOperator, IEEESqrtOperator>());
}

ScalarFunction CbrtFun::GetFunction() {
  return NonDecreasing(MathFunction<CbrtOperator>());
}

ScalarFunction LnFun::GetFunction() {
  return NonDecreasing(
    CheckedMathFunction<PositiveInputWrapper<LnOperator>, LnOperator>());
}

ScalarFunction Log2Fun::GetFunction() {
  return NonDecreasing(
    CheckedMathFunction<PositiveInputWrapper<Log2Operator>, Log2Operator>());
}

ScalarFunction Log10Fun::GetFunction() {
  return NonDecreasing(
    CheckedMathFunction<PositiveInputWrapper<Log10Operator>, Log10Operator>());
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
  funcs.AddFunction(Log10Fun::GetFunction());
  // the two-arg log(base, x) is only monotone in x for a fixed base, and
  // decreasing for base < 1, so it is left unannotated.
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

ScalarFunction DegreesFun::GetFunction() {
  return NonDecreasing(MathFunction<MathOperator<[](double input) {
    return input * (180 / std::numbers::pi);
  }>>());
}

ScalarFunction RadiansFun::GetFunction() {
  return NonDecreasing(MathFunction<MathOperator<[](double input) {
    return input * (std::numbers::pi / 180);
  }>>());
}

//===--------------------------------------------------------------------===//
// isnan
//===--------------------------------------------------------------------===//
namespace {

struct IsNanOperator {
  template<typename TA, typename TR>
  static TR Operation(TA input) {
    return Value::IsNan(input);
  }
};

std::unique_ptr<BaseStatistics> PropagateIsNanStats(
  ClientContext&, FunctionStatisticsInput& input) {
  D_ASSERT(input.child_stats.size() == 1);
  auto& child_stats = input.child_stats[0];
  if (!NumericStats::HasMinMax(child_stats)) {
    return nullptr;
  }

  // NaN sorts above every other floating-point value, so a non-NaN maximum
  // proves there is no NaN.
  const bool max_is_nan = irs::Resolve<PhysicalTypeAxis<float, double>>(
    input.expr.GetChildren()[0]->GetReturnType().InternalType(),
    [&]<typename T> {
      return Value::IsNan(NumericStats::GetMax<T>(child_stats));
    });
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
  ScalarFunctionSet functions;
  AddPredicates<IsNanOperator, float, double>(functions);
  functions.ApplyToFunctions([](ScalarFunction& function) {
    function.SetStatisticsCallback(PropagateIsNanStats);
  });
  return functions;
}

//===--------------------------------------------------------------------===//
// signbit, isinf, isfinite
//===--------------------------------------------------------------------===//
namespace {

struct SignBitOperator {
  template<typename TA, typename TR>
  static TR Operation(TA input) {
    return std::signbit(input);
  }
};

struct IsInfiniteOperator {
  template<typename TA, typename TR>
  static TR Operation(TA input) {
    if constexpr (std::is_floating_point_v<TA>) {
      return std::isinf(input);
    } else {
      return !Value::IsFinite(input);
    }
  }
};

struct IsFiniteOperator {
  template<typename TA, typename TR>
  static TR Operation(TA input) {
    return Value::IsFinite(input);
  }
};

}  // namespace

ScalarFunctionSet SignBitFun::GetFunctions() {
  ScalarFunctionSet functions;
  AddPredicates<SignBitOperator, float, double>(functions);
  return functions;
}

ScalarFunctionSet IsInfiniteFun::GetFunctions() {
  ScalarFunctionSet functions("isinf");
  AddPredicates<IsInfiniteOperator, float, double, date_t, timestamp_t,
                timestamp_tz_t>(functions);
  return functions;
}

ScalarFunctionSet IsFiniteFun::GetFunctions() {
  ScalarFunctionSet functions;
  AddPredicates<IsFiniteOperator, float, double, date_t, timestamp_t,
                timestamp_tz_t, interval_t>(functions);
  return functions;
}

//===--------------------------------------------------------------------===//
// trigonometric functions, gamma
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
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                      ERR_MSG("input is out of range"));
    }
    return OP::template Operation<INPUT_TYPE, RESULT_TYPE>(input);
  }
};

template<typename OP, double MINIMUM,
         double MAXIMUM = std::numeric_limits<double>::infinity()>
struct DomainWrapper {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(INPUT_TYPE input) {
    if (input < MINIMUM || input > MAXIMUM) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                      ERR_MSG("input is out of range"));
    }
    return OP::template Operation<INPUT_TYPE, RESULT_TYPE>(input);
  }
};

IRS_NO_INLINE double CheckedGamma(double input) {
  const double result = std::tgamma(input);
  if (result != 0 && std::isfinite(result)) {
    return result;
  }
  if (result == 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                    ERR_MSG("value out of range: underflow"));
  }
  if (!std::isnan(input) && input != std::numeric_limits<double>::infinity()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                    ERR_MSG("value out of range: overflow"));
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

IRS_NO_INLINE double CheckedLogGamma(double input) {
  const double result = std::lgamma(input);
  if (std::isinf(result) && std::isfinite(input)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                    ERR_MSG("value out of range: overflow"));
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

using SinOperator = MathOperator<[](double input) { return std::sin(input); }>;
using CosOperator = MathOperator<[](double input) { return std::cos(input); }>;
using TanOperator = MathOperator<[](double input) { return std::tan(input); }>;
using CotOperator =
  MathOperator<[](double input) { return 1.0 / std::tan(input); }>;
using AsinOperator =
  MathOperator<[](double input) { return std::asin(input); }>;
using AcosOperator =
  MathOperator<[](double input) { return std::acos(input); }>;
using AtanOperator =
  MathOperator<[](double input) { return std::atan(input); }>;
using SinhOperator =
  MathOperator<[](double input) { return std::sinh(input); }>;
using CoshOperator =
  MathOperator<[](double input) { return std::cosh(input); }>;
using TanhOperator =
  MathOperator<[](double input) { return std::tanh(input); }>;
using AsinhOperator =
  MathOperator<[](double input) { return std::asinh(input); }>;
using AcoshOperator =
  MathOperator<[](double input) { return std::acosh(input); }>;
using AtanhOperator =
  MathOperator<[](double input) { return std::atanh(input); }>;
using IEEEGammaOperator =
  MathOperator<[](double input) { return std::tgamma(input); }>;
using IEEELogGammaOperator =
  MathOperator<[](double input) { return std::lgamma(input); }>;

}  // namespace

ScalarFunction SinFun::GetFunction() {
  return CheckedMathFunction<NoInfiniteDoubleWrapper<SinOperator>,
                             SinOperator>();
}

ScalarFunction CosFun::GetFunction() {
  return CheckedMathFunction<NoInfiniteDoubleWrapper<CosOperator>,
                             CosOperator>();
}

ScalarFunction TanFun::GetFunction() {
  return CheckedMathFunction<NoInfiniteDoubleWrapper<TanOperator>,
                             TanOperator>();
}

ScalarFunction CotFun::GetFunction() {
  return CheckedMathFunction<NoInfiniteDoubleWrapper<CotOperator>,
                             CotOperator>();
}

ScalarFunction AsinFun::GetFunction() {
  return CheckedMathFunction<DomainWrapper<AsinOperator, -1.0, 1.0>,
                             AsinOperator>();
}

ScalarFunction AcosFun::GetFunction() {
  return CheckedMathFunction<DomainWrapper<AcosOperator, -1.0, 1.0>,
                             AcosOperator>();
}

ScalarFunction AcoshFun::GetFunction() {
  return CheckedMathFunction<DomainWrapper<AcoshOperator, 1.0>,
                             AcoshOperator>();
}

ScalarFunction AtanhFun::GetFunction() {
  return CheckedMathFunction<DomainWrapper<AtanhOperator, -1.0, 1.0>,
                             AtanhOperator>();
}

ScalarFunction AtanFun::GetFunction() {
  return NonDecreasing(MathFunction<AtanOperator>());
}

ScalarFunction SinhFun::GetFunction() {
  return NonDecreasing(MathFunction<SinhOperator>());
}

ScalarFunction TanhFun::GetFunction() {
  return NonDecreasing(MathFunction<TanhOperator>());
}

ScalarFunction AsinhFun::GetFunction() {
  return NonDecreasing(MathFunction<AsinhOperator>());
}

ScalarFunction CoshFun::GetFunction() { return MathFunction<CoshOperator>(); }

ScalarFunction GammaFun::GetFunction() {
  return CheckedMathFunction<GammaOperator, IEEEGammaOperator>();
}

ScalarFunction LogGammaFun::GetFunction() {
  return CheckedMathFunction<LogGammaOperator, IEEELogGammaOperator>();
}

//===--------------------------------------------------------------------===//
// atan2
//===--------------------------------------------------------------------===//
namespace {

struct ATan2 {
  template<typename TA, typename TB, typename TR>
  static TR Operation(TA left, TB right) {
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
// factorial(), !
//===--------------------------------------------------------------------===//
namespace {

struct FactorialOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA left) {
    if (left < 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                      ERR_MSG("factorial of a negative number is undefined"));
    }
    TR ret = 1;
    for (TA i = 2; i <= left; i++) {
      if (!TryMultiplyOperator::Operation(ret, TR(i), ret)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                        ERR_MSG("Value out of range"));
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

ScalarFunction EvenFun::GetFunction() { return MathFunction<EvenOperator>(); }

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
  static TR Operation(TA left, TB right) {
    return GreatestCommonDivisor(left, right);
  }
};

}  // namespace

ScalarFunctionSet GreatestCommonDivisorFun::GetFunctions() {
  ScalarFunctionSet functions;
  functions.AddFunction(
    NameXYFunction<int32_t, GreatestCommonDivisorOperator>());
  functions.AddFunction(
    NameXYFunction<int64_t, GreatestCommonDivisorOperator>());
  functions.AddFunction(
    NameXYFunction<hugeint_t, GreatestCommonDivisorOperator>());
  functions.SetFallible();
  return functions;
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
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                        ERR_MSG("lcm value is out of range"));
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
  ScalarFunctionSet functions;
  functions.AddFunction(NameXYFunction<int32_t, LeastCommonMultipleOperator>());
  functions.AddFunction(NameXYFunction<int64_t, LeastCommonMultipleOperator>());
  functions.AddFunction(
    NameXYFunction<hugeint_t, LeastCommonMultipleOperator>());
  functions.SetFallible();
  return functions;
}

//===--------------------------------------------------------------------===//
// binom(), C()
//===--------------------------------------------------------------------===//
namespace {

struct BinomOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    if (left < 0 || right < 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("binom with negative input is undefined"));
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
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                        ERR_MSG("Value out of range"));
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
