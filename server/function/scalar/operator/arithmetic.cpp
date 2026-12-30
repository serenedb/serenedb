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

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <memory>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/bignum_t.hpp"
#include "iresearch/types/date.hpp"
#include "iresearch/types/decimal.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/operator/add.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/types/operator/subtract.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/conversion_exception.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "server/function/scalar/date/interval_shift.hpp"
#include "server/function/scalar/operator/functions.hpp"
#include "server/function/scalar/operator/interpolate.hpp"
#include "server/function/scalar/operator/negate.hpp"
#include "server/function/scalar/operator/numeric_binary.hpp"
#include "server/function/scalar/operator/operators.hpp"
#include "server/function/scalar/operator/overflow_check_function.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar_function.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

template<typename OP>
static scalar_function_t GetScalarIntegerFunction(PhysicalType type) {
  switch (type) {
    case PhysicalType::INT8:
      return &ScalarFunction::BinaryFunction<int8_t, int8_t, int8_t, OP>;
    case PhysicalType::INT16:
      return &ScalarFunction::BinaryFunction<int16_t, int16_t, int16_t, OP>;
    case PhysicalType::INT32:
      return &ScalarFunction::BinaryFunction<int32_t, int32_t, int32_t, OP>;
    case PhysicalType::INT64:
      return &ScalarFunction::BinaryFunction<int64_t, int64_t, int64_t, OP>;
    case PhysicalType::INT128:
      return &ScalarFunction::BinaryFunction<hugeint_t, hugeint_t, hugeint_t,
                                             OP>;
    case PhysicalType::UINT8:
      return &ScalarFunction::BinaryFunction<uint8_t, uint8_t, uint8_t, OP>;
    case PhysicalType::UINT16:
      return &ScalarFunction::BinaryFunction<uint16_t, uint16_t, uint16_t, OP>;
    case PhysicalType::UINT32:
      return &ScalarFunction::BinaryFunction<uint32_t, uint32_t, uint32_t, OP>;
    case PhysicalType::UINT64:
      return &ScalarFunction::BinaryFunction<uint64_t, uint64_t, uint64_t, OP>;
    case PhysicalType::UINT128:
      return &ScalarFunction::BinaryFunction<uhugeint_t, uhugeint_t, uhugeint_t,
                                             OP>;
    default:
      throw NotImplementedException(
        "Unimplemented type for GetScalarBinaryFunction: %s",
        magic_enum::enum_name(type));
  }
}

template<typename OP>
static scalar_function_t GetScalarBinaryFunction(PhysicalType type) {
  switch (type) {
    case PhysicalType::FLOAT:
      return &ScalarFunction::BinaryFunction<float, float, float, OP>;
    case PhysicalType::DOUBLE:
      return &ScalarFunction::BinaryFunction<double, double, double, OP>;
    default:
      return GetScalarIntegerFunction<OP>(type);
  }
}

template<typename T>
static Value NumericStatsValue(const LogicalType& type, T value) {
  D_ASSERT(type.IsNumeric());
  switch (type.InternalType()) {
    case PhysicalType::FLOAT:
      return Value::FLOAT(static_cast<float>(value));
    case PhysicalType::DOUBLE:
      return Value::DOUBLE(static_cast<double>(value));
    default:
      return Value::Numeric(type, static_cast<int64_t>(value));
  }
}

static Value NumericStatsValue(const LogicalType& type, hugeint_t value) {
  D_ASSERT(type.IsNumeric());
  if (type.id() == LogicalTypeId::DECIMAL) {
    return Value::DECIMAL(value, DecimalType::GetWidth(type),
                          DecimalType::GetScale(type));
  }
  return Value::Numeric(type, value);
}

static Value NumericStatsValue(const LogicalType& type, uint64_t value) {
  D_ASSERT(type.IsNumeric());
  return Value::Numeric(type, uhugeint_t(value));
}

static Value NumericStatsValue(const LogicalType& type, uhugeint_t value) {
  D_ASSERT(type.IsNumeric());
  return Value::Numeric(type, value);
}

template<typename T>
static bool WidenFloatingBounds(const LogicalType& type, Value& new_min,
                                Value& new_max) {
  auto min = new_min.GetValue<T>();
  auto max = new_max.GetValue<T>();
  if (!Value::IsFinite(min) || !Value::IsFinite(max)) {
    return false;
  }
  min = std::nextafter(min, -std::numeric_limits<T>::infinity());
  max = std::nextafter(max, std::numeric_limits<T>::infinity());

  new_min = NumericStatsValue(type, min);
  new_max = NumericStatsValue(type, max);
  return true;
}

template<typename BASEOP>
struct FloatingTryOperator {
  template<typename T>
  static bool Operation(T left, T right, T& result) {
    if (!Value::IsFinite(left) || !Value::IsFinite(right)) {
      return false;
    }
    result = BASEOP::template Operation<T, T, T>(left, right);
    return Value::IsFinite(result);
  }
};

//===--------------------------------------------------------------------===//
// + [add]
//===--------------------------------------------------------------------===//
namespace {

struct AddPropagateStatistics {
  template<typename T, typename OP>
  static bool Operation(const LogicalType& type, BaseStatistics& lstats,
                        BaseStatistics& rstats, Value& new_min,
                        Value& new_max) {
    T min, max;
    // new min is min+min
    if (!OP::Operation(NumericStats::GetMin<T>(lstats),
                       NumericStats::GetMin<T>(rstats), min)) {
      return true;
    }
    // new max is max+max
    if (!OP::Operation(NumericStats::GetMax<T>(lstats),
                       NumericStats::GetMax<T>(rstats), max)) {
      return true;
    }

    new_min = NumericStatsValue(type, min);
    new_max = NumericStatsValue(type, max);
    return false;
  }
};

struct SubtractPropagateStatistics {
  template<typename T, typename OP>
  static bool Operation(const LogicalType& type, BaseStatistics& lstats,
                        BaseStatistics& rstats, Value& new_min,
                        Value& new_max) {
    T min, max;
    if (!OP::Operation(NumericStats::GetMin<T>(lstats),
                       NumericStats::GetMax<T>(rstats), min)) {
      return true;
    }
    if (!OP::Operation(NumericStats::GetMax<T>(lstats),
                       NumericStats::GetMin<T>(rstats), max)) {
      return true;
    }
    new_min = NumericStatsValue(type, min);
    new_max = NumericStatsValue(type, max);
    return false;
  }
};

struct DecimalArithmeticBindData : public FunctionData {
  DecimalArithmeticBindData() : check_overflow(false) {}

  std::unique_ptr<FunctionData> Copy() const override {
    auto res = std::make_unique<DecimalArithmeticBindData>();
    res->check_overflow = check_overflow;
    return std::move(res);
  }

  bool Equals(const FunctionData& other_p) const override {
    const auto& other = downCast<DecimalArithmeticBindData>(other_p);
    return other.check_overflow == check_overflow;
  }

  bool check_overflow;
};

template<typename OP, typename PROPAGATE, typename BASEOP>
std::unique_ptr<BaseStatistics> PropagateNumericStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  auto& child_stats = input.child_stats;
  auto& expr = input.expr;
  D_ASSERT(child_stats.size() == 2);
  // can only propagate stats if the children have stats
  auto& lstats = child_stats[0];
  auto& rstats = child_stats[1];
  Value new_min, new_max;
  bool potential_overflow = true;
  if (NumericStats::HasMinMax(lstats) && NumericStats::HasMinMax(rstats)) {
    switch (expr.GetReturnType().InternalType()) {
      case PhysicalType::INT8:
        potential_overflow = PROPAGATE::template Operation<int8_t, OP>(
          expr.GetReturnType(), lstats, rstats, new_min, new_max);
        break;
      case PhysicalType::INT16:
        potential_overflow = PROPAGATE::template Operation<int16_t, OP>(
          expr.GetReturnType(), lstats, rstats, new_min, new_max);
        break;
      case PhysicalType::INT32:
        potential_overflow = PROPAGATE::template Operation<int32_t, OP>(
          expr.GetReturnType(), lstats, rstats, new_min, new_max);
        break;
      case PhysicalType::INT64:
        potential_overflow = PROPAGATE::template Operation<int64_t, OP>(
          expr.GetReturnType(), lstats, rstats, new_min, new_max);
        break;
      case PhysicalType::INT128:
        potential_overflow = PROPAGATE::template Operation<hugeint_t, OP>(
          expr.GetReturnType(), lstats, rstats, new_min, new_max);
        break;
      case PhysicalType::UINT8:
        potential_overflow = PROPAGATE::template Operation<uint8_t, OP>(
          expr.GetReturnType(), lstats, rstats, new_min, new_max);
        break;
      case PhysicalType::UINT16:
        potential_overflow = PROPAGATE::template Operation<uint16_t, OP>(
          expr.GetReturnType(), lstats, rstats, new_min, new_max);
        break;
      case PhysicalType::UINT32:
        potential_overflow = PROPAGATE::template Operation<uint32_t, OP>(
          expr.GetReturnType(), lstats, rstats, new_min, new_max);
        break;
      case PhysicalType::UINT64:
        potential_overflow = PROPAGATE::template Operation<uint64_t, OP>(
          expr.GetReturnType(), lstats, rstats, new_min, new_max);
        break;
      case PhysicalType::UINT128:
        potential_overflow = PROPAGATE::template Operation<uhugeint_t, OP>(
          expr.GetReturnType(), lstats, rstats, new_min, new_max);
        break;
      default:
        return nullptr;
    }
  }
  if (potential_overflow) {
    new_min = Value(expr.GetReturnType());
    new_max = Value(expr.GetReturnType());
  } else {
    // no potential overflow: replace with non-overflowing operator
    if (input.bind_data) {
      auto& bind_data = downCast<DecimalArithmeticBindData>(*input.bind_data);
      bind_data.check_overflow = false;
    }
    expr.FunctionMutable().SetFunctionCallback(
      GetScalarIntegerFunction<BASEOP>(expr.GetReturnType().InternalType()));
  }
  auto result = NumericStats::CreateEmpty(expr.GetReturnType());
  NumericStats::SetMin(result, new_min);
  NumericStats::SetMax(result, new_max);
  result.CombineValidity(lstats, rstats);
  return result.ToUnique();
}

template<typename PROPAGATE, typename BASEOP>
std::unique_ptr<BaseStatistics> PropagateFloatingStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  auto& child_stats = input.child_stats;
  auto& expr = input.expr;
  D_ASSERT(child_stats.size() == 2);

  auto& return_type = expr.GetReturnType();

  auto& lstats = child_stats[0];
  auto& rstats = child_stats[1];
  if (!NumericStats::HasMinMax(lstats) || !NumericStats::HasMinMax(rstats)) {
    return nullptr;
  }

  Value new_min, new_max;
  bool failed;
  switch (return_type.InternalType()) {
    case PhysicalType::FLOAT:
      failed =
        PROPAGATE::template Operation<float, FloatingTryOperator<BASEOP>>(
          return_type, lstats, rstats, new_min, new_max);
      if (failed ||
          !WidenFloatingBounds<float>(return_type, new_min, new_max)) {
        return nullptr;
      }
      break;
    case PhysicalType::DOUBLE:
      failed =
        PROPAGATE::template Operation<double, FloatingTryOperator<BASEOP>>(
          return_type, lstats, rstats, new_min, new_max);
      if (failed ||
          !WidenFloatingBounds<double>(return_type, new_min, new_max)) {
        return nullptr;
      }
      break;
    default:
      return nullptr;
  }

  auto result = NumericStats::CreateEmpty(return_type);
  NumericStats::SetMin(result, new_min);
  NumericStats::SetMax(result, new_max);
  result.CombineValidity(lstats, rstats);
  return result.ToUnique();
}

template<bool IS_MODULO = false>
std::unique_ptr<DecimalArithmeticBindData> BindDecimalArithmetic(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  auto bind_data = std::make_unique<DecimalArithmeticBindData>();

  // get the max width and scale of the input arguments
  uint8_t max_width = 0, max_scale = 0, max_width_over_scale = 0;
  for (idx_t i = 0; i < arguments.size(); i++) {
    if (arguments[i]->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
      continue;
    }
    uint8_t width, scale;
    auto can_convert =
      arguments[i]->GetReturnType().GetDecimalProperties(width, scale);
    if (!can_convert) {
      throw InternalException("Could not convert type %s to a decimal.",
                              arguments[i]->GetReturnType().ToString());
    }
    if (width > max_width) {
      max_width = width;
    }
    max_scale = std::max<uint8_t>(scale, max_scale);
    max_width_over_scale =
      std::max<uint8_t>(width - scale, max_width_over_scale);
  }
  D_ASSERT(max_width > 0);
  uint8_t required_width =
    std::max<uint8_t>(max_scale + max_width_over_scale, max_width);
  if (!IS_MODULO) {
    // for addition/subtraction, we add 1 to the width to ensure we don't
    // overflow
    required_width = NumericCast<uint8_t>(required_width + 1);
  }
  if (required_width > Decimal::MAX_WIDTH_DECIMAL) {
    // target width does not fit in decimal at all: truncate the scale and
    // perform overflow detection
    bind_data->check_overflow = true;
    required_width = Decimal::MAX_WIDTH_DECIMAL;
  }
  // arithmetic between two decimal arguments: check the types of the input
  // arguments
  LogicalType result_type = LogicalType::DECIMAL(required_width, max_scale);
  // we cast all input types to the specified type
  for (idx_t i = 0; i < arguments.size(); i++) {
    // first check if the cast is necessary
    // if the argument has a matching scale and internal type as the output
    // type, no casting is necessary
    auto& argument_type = arguments[i]->GetReturnType();
    uint8_t width, scale;
    argument_type.GetDecimalProperties(width, scale);
    if (scale == DecimalType::GetScale(result_type) &&
        argument_type.InternalType() == result_type.InternalType()) {
      bound_function.GetArguments()[i] = argument_type;
    } else {
      bound_function.GetArguments()[i] = result_type;
    }
  }
  bound_function.SetReturnType(result_type);
  return bind_data;
}

template<typename OP, typename OPOVERFLOWCHECK, bool IS_SUBTRACT = false>
std::unique_ptr<FunctionData> BindDecimalAddSubtract(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();

  auto bind_data = BindDecimalArithmetic(input);

  // now select the physical function to execute
  auto& result_type = bound_function.GetReturnType();
  if (bind_data->check_overflow) {
    bound_function.SetFunctionCallback(
      GetScalarBinaryFunction<OPOVERFLOWCHECK>(result_type.InternalType()));
  } else {
    bound_function.SetFunctionCallback(
      GetScalarBinaryFunction<OP>(result_type.InternalType()));
  }
  if (IS_SUBTRACT) {
    bound_function.SetStatisticsCallback(
      PropagateNumericStats<TryDecimalSubtract, SubtractPropagateStatistics,
                            SubtractOperator>);
  } else {
    bound_function.SetStatisticsCallback(
      PropagateNumericStats<TryDecimalAdd, AddPropagateStatistics,
                            AddOperator>);
  }
  return std::move(bind_data);
}

void SerializeDecimalArithmetic(Serializer& serializer,
                                const optional_ptr<FunctionData> bind_data_p,
                                const BoundScalarFunction& function) {
  auto& bind_data = downCast<DecimalArithmeticBindData>(*bind_data_p);
  serializer.WriteProperty(100, "check_overflow", bind_data.check_overflow);
  serializer.WriteProperty(101, "return_type", function.GetReturnType());
  serializer.WriteProperty(102, "arguments", function.GetArguments());
}

// TODO this is partially duplicated from the bind
template<typename OP, typename OPOVERFLOWCHECK, bool IS_SUBTRACT = false>
std::unique_ptr<FunctionData> DeserializeDecimalArithmetic(
  Deserializer& deserializer, BoundScalarFunction& bound_function) {
  // // re-change the function pointers
  auto check_overflow = deserializer.ReadProperty<bool>(100, "check_overflow");
  auto return_type = deserializer.ReadProperty<LogicalType>(101, "return_type");
  auto arguments =
    deserializer.ReadProperty<std::vector<LogicalType>>(102, "arguments");
  if (check_overflow) {
    bound_function.SetFunctionCallback(
      GetScalarBinaryFunction<OPOVERFLOWCHECK>(return_type.InternalType()));
  } else {
    bound_function.SetFunctionCallback(
      GetScalarBinaryFunction<OP>(return_type.InternalType()));
  }
  bound_function.SetStatisticsCallback(
    nullptr);  // TODO we likely dont want to do stats prop again
  bound_function.SetReturnType(return_type);
  bound_function.GetArguments() = arguments;

  auto bind_data = std::make_unique<DecimalArithmeticBindData>();
  bind_data->check_overflow = check_overflow;
  return std::move(bind_data);
}

std::unique_ptr<FunctionData> NopDecimalBind(BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();

  bound_function.SetReturnType(arguments[0]->GetReturnType());
  bound_function.GetArguments()[0] = arguments[0]->GetReturnType();
  return nullptr;
}

bool IntegerOverflowWraps(ClientContext& context) {
  return Settings::Get<IntegerOverflowSetting>(context) ==
         IntegerOverflowMode::WRAP;
}

void BindWrappingArithmetic(BoundScalarFunction& bound_function,
                            scalar_function_t function) {
  bound_function.SetFunctionCallback(std::move(function));
  bound_function.SetErrorMode(FunctionErrors::CANNOT_ERROR);
  bound_function.DropArgProperties();
}

template<typename CHECKED_OP>
std::unique_ptr<FunctionData> BindIntegerArithmetic(
  BindScalarFunctionInput& input) {
  if (IntegerOverflowWraps(input.GetClientContext())) {
    auto& bound_function = input.GetBoundFunction();
    BindWrappingArithmetic(
      bound_function,
      GetOverflowCheckFunction<CHECKED_OP, IntegerOverflowMode::WRAP>(
        bound_function.GetReturnType().InternalType()));
  }
  return nullptr;
}

template<idx_t INTERVAL>
std::unique_ptr<FunctionData> BindTimestampShift(
  BindScalarFunctionInput& input) {
  CheckOrderUnderShift(input, INTERVAL, DayLength::Fixed);
  return nullptr;
}

}  // namespace

bool ArithmeticWraps(const BoundFunctionExpression& arithmetic) {
  return arithmetic.GetReturnType().IsIntegral() &&
         arithmetic.Function().GetErrorMode() == FunctionErrors::CANNOT_ERROR;
}

ScalarFunction AddFunction::GetFunction(const LogicalType& type) {
  D_ASSERT(type.IsNumeric());
  auto fn = type.id() == LogicalTypeId::DECIMAL
              ? ScalarFunction("+", {type}, type, ScalarFunction::NopFunction,
                               NopDecimalBind)
              : ScalarFunction("+", {type}, type, ScalarFunction::NopFunction);
  fn.SetUnaryArgProperties(ArgProperties().StrictlyIncreasing());
  return fn;
}

static void BignumAdd(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  BinaryExecutor::Execute<bignum_t, bignum_t, string_t>(
    args.data[0], args.data[1], result, [&](bignum_t a, bignum_t b) {
      const BignumIntermediate lhs(a);
      const BignumIntermediate rhs(b);
      return BignumIntermediate::Add(heap, lhs, rhs);
    });
}

static void BignumSubtract(DataChunk& args, ExpressionState& state,
                           Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  std::vector<data_t> negated;
  BinaryExecutor::Execute<bignum_t, bignum_t, string_t>(
    args.data[0], args.data[1], result, [&](bignum_t a, bignum_t b) {
      const BignumIntermediate lhs(a);
      BignumIntermediate rhs(b);
      negated.assign(rhs.data, rhs.data + rhs.size);
      rhs.data = negated.data();
      rhs.NegateInPlace();
      return BignumIntermediate::Add(heap, lhs, rhs);
    });
}

static void BignumNegate(DataChunk& args, ExpressionState& state,
                         Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  UnaryExecutor::Execute<bignum_t, string_t>(args.data[0], result,
                                             [&](bignum_t a) {
                                               const BignumIntermediate lhs(a);
                                               return lhs.Negate(heap);
                                             });
}

ScalarFunction AddFunction::GetFunction(const LogicalType& left_type,
                                        const LogicalType& right_type) {
  const auto inc = ArgProperties().StrictlyIncreasing();
  const auto unset = ArgProperties();
  if (left_type.IsNumeric() && left_type.id() == right_type.id()) {
    if (left_type.id() == LogicalTypeId::DECIMAL) {
      auto function = ScalarFunction(
        "+", {left_type, right_type}, left_type, nullptr,
        BindDecimalAddSubtract<AddOperator, DecimalAddOverflowCheck>);
      function.SetFallible();
      function.SetSerializeCallback(SerializeDecimalArithmetic);
      function.SetDeserializeCallback(
        DeserializeDecimalArithmetic<AddOperator, DecimalAddOverflowCheck>);
      function.SetArgProperties({inc, inc});
      return function;
    } else if (left_type.IsIntegral()) {
      ScalarFunction function(
        "+", {left_type, right_type}, left_type,
        GetOverflowCheckFunction<AddOperatorOverflowCheck,
                                 IntegerOverflowMode::ERROR>(
          left_type.InternalType()),
        BindIntegerArithmetic<AddOperatorOverflowCheck>,
        PropagateNumericStats<TryAddOperator, AddPropagateStatistics,
                              AddOperator>);
      function.SetFallible();
      function.SetArgProperties({inc, inc});
      return function;
    } else if (left_type.IsFloating()) {
      ScalarFunction function(
        "+", {left_type, right_type}, left_type,
        GetScalarBinaryFunction<AddOperator>(left_type.InternalType()));
      function.SetFallible();
      function.SetArgProperties({inc, inc});
      function.SetStatisticsCallback(
        PropagateFloatingStats<AddPropagateStatistics, AddOperator>);
      return function;
    } else {
      ScalarFunction function(
        "+", {left_type, right_type}, left_type,
        GetScalarBinaryFunction<AddOperator>(left_type.InternalType()));
      function.SetFallible();
      function.SetArgProperties({inc, inc});
      return function;
    }
  }

  switch (left_type.id()) {
    case LogicalTypeId::BIGNUM:
      if (right_type.id() == LogicalTypeId::BIGNUM) {
        ScalarFunction function("+", {left_type, right_type},
                                LogicalType::BIGNUM, BignumAdd);
        function.SetFallible();
        function.SetArgProperties({inc, inc});
        return function;
      }
      break;

    case LogicalTypeId::DATE:
      if (right_type.id() == LogicalTypeId::INTEGER) {
        ScalarFunction function(
          "+", {left_type, right_type}, LogicalType::DATE,
          ScalarFunction::BinaryFunction<date_t, int32_t, date_t, AddOperator>);
        function.SetFallible();
        function.SetArgProperties({inc, inc});
        return function;
      } else if (right_type.id() == LogicalTypeId::INTERVAL) {
        ScalarFunction function(
          "+", {left_type, right_type}, LogicalType::TIMESTAMP,
          ScalarFunction::BinaryFunction<date_t, interval_t, timestamp_t,
                                         AddOperator>);
        function.SetFallible();
        // INTERVAL ordering uses 30-day months but DATE arithmetic uses
        // calendar months, e.g. '2025-02-01' + INTERVAL '29 days' =
        // '2025-03-02' > + INTERVAL '1 month' = '2025-03-01'.
        function.SetArgProperties({ArgProperties().NonDecreasing(), unset});
        return function;
      } else if (right_type.id() == LogicalTypeId::TIME) {
        ScalarFunction function(
          "+", {left_type, right_type}, LogicalType::TIMESTAMP,
          ScalarFunction::BinaryFunction<date_t, dtime_t, timestamp_t,
                                         AddOperator>);
        function.SetFallible();
        return function;
      } else if (right_type.id() == LogicalTypeId::TIME_TZ) {
        // DATE + TIME_TZ -> TIMESTAMP_TZ orders in UTC, but TIME_TZ ordering
        // does not agree with UTC instant ordering -- corner-evaluation picks
        // the wrong extremum.
        ScalarFunction function(
          "+", {left_type, right_type}, LogicalType::TIMESTAMP_TZ,
          ScalarFunction::BinaryFunction<date_t, dtime_tz_t, timestamp_t,
                                         AddOperator>);
        function.SetFallible();
        return function;
      }
      break;
    case LogicalTypeId::INTEGER:
      if (right_type.id() == LogicalTypeId::DATE) {
        ScalarFunction function(
          "+", {left_type, right_type}, right_type,
          ScalarFunction::BinaryFunction<int32_t, date_t, date_t, AddOperator>);
        function.SetFallible();
        function.SetArgProperties({inc, inc});
        return function;
      }
      break;
    case LogicalTypeId::INTERVAL:
      if (right_type.id() == LogicalTypeId::INTERVAL) {
        ScalarFunction function(
          "+", {left_type, right_type}, LogicalType::INTERVAL,
          ScalarFunction::BinaryFunction<interval_t, interval_t, interval_t,
                                         AddOperator>);
        function.SetFallible();
        function.SetArgProperties({inc, inc});
        return function;
      } else if (right_type.id() == LogicalTypeId::DATE) {
        ScalarFunction function(
          "+", {left_type, right_type}, LogicalType::TIMESTAMP,
          ScalarFunction::BinaryFunction<interval_t, date_t, timestamp_t,
                                         AddOperator>);
        function.SetFallible();
        function.SetArgProperties({unset, ArgProperties().NonDecreasing()});
        return function;
      } else if (right_type.id() == LogicalTypeId::TIME) {
        // TIME +/- INTERVAL wraps modulo 24h.
        ScalarFunction function(
          "+", {left_type, right_type}, LogicalType::TIME,
          ScalarFunction::BinaryFunction<interval_t, dtime_t, dtime_t,
                                         AddTimeOperator>);
        function.SetFallible();
        return function;
      } else if (right_type.id() == LogicalTypeId::TIME_TZ) {
        ScalarFunction function(
          "+", {left_type, right_type}, LogicalType::TIME_TZ,
          ScalarFunction::BinaryFunction<interval_t, dtime_tz_t, dtime_tz_t,
                                         AddTimeOperator>);
        function.SetFallible();
        return function;
      } else if (right_type.id() == LogicalTypeId::TIMESTAMP) {
        ScalarFunction function(
          "+", {left_type, right_type}, LogicalType::TIMESTAMP,
          ScalarFunction::BinaryFunction<interval_t, timestamp_t, timestamp_t,
                                         AddOperator>);
        function.SetFallible();
        function.SetArgProperties({unset, inc});
        function.SetBindCallback(BindTimestampShift<0>);
        return function;
      }
      break;
    case LogicalTypeId::TIME:
      if (right_type.id() == LogicalTypeId::INTERVAL) {
        ScalarFunction function(
          "+", {left_type, right_type}, LogicalType::TIME,
          ScalarFunction::BinaryFunction<dtime_t, interval_t, dtime_t,
                                         AddTimeOperator>);
        function.SetFallible();
        return function;
      } else if (right_type.id() == LogicalTypeId::DATE) {
        ScalarFunction function(
          "+", {left_type, right_type}, LogicalType::TIMESTAMP,
          ScalarFunction::BinaryFunction<dtime_t, date_t, timestamp_t,
                                         AddOperator>);
        function.SetFallible();
        return function;
      }
      break;
    case LogicalTypeId::TIME_TZ:
      if (right_type.id() == LogicalTypeId::DATE) {
        ScalarFunction function(
          "+", {left_type, right_type}, LogicalType::TIMESTAMP_TZ,
          ScalarFunction::BinaryFunction<dtime_tz_t, date_t, timestamp_t,
                                         AddOperator>);
        function.SetFallible();
        return function;
      } else if (right_type.id() == LogicalTypeId::INTERVAL) {
        ScalarFunction function(
          "+", {left_type, right_type}, LogicalType::TIME_TZ,
          ScalarFunction::BinaryFunction<dtime_tz_t, interval_t, dtime_tz_t,
                                         AddTimeOperator>);
        function.SetFallible();
        return function;
      }
      break;
    case LogicalTypeId::TIMESTAMP:
      if (right_type.id() == LogicalTypeId::INTERVAL) {
        ScalarFunction function(
          "+", {left_type, right_type}, LogicalType::TIMESTAMP,
          ScalarFunction::BinaryFunction<timestamp_t, interval_t, timestamp_t,
                                         AddOperator>);
        function.SetFallible();
        function.SetArgProperties(
          {ArgProperties().StrictlyIncreasing(), ArgProperties()});
        function.SetBindCallback(BindTimestampShift<1>);
        return function;
      }
      break;
    default:
      break;
  }
  // LCOV_EXCL_START
  throw NotImplementedException("AddFunction for types %s, %s",
                                magic_enum::enum_name(left_type.id()),
                                magic_enum::enum_name(right_type.id()));
  // LCOV_EXCL_STOP
}

// The overloads built up in this file leave their signature's parameter names
// at the auto-generated "colN" default; name unary/binary numeric operators
// consistently with the rest of the catalog (x / left,right) without touching
// overloads (e.g. list_concat, merged into "+") that already have real names.
static void NameOperatorParameters(ScalarFunction& fun) {
  auto& sig = fun.GetSignature();
  if (sig.GetParameterCount() == 1) {
    if (sig.GetParameter(0).GetName() == "col0") {
      sig.GetParameter(0).SetName("x");
    }
  } else if (sig.GetParameterCount() == 2) {
    if (sig.GetParameter(0).GetName() == "col0") {
      sig.GetParameter(0).SetName("left");
    }
    if (sig.GetParameter(1).GetName() == "col1") {
      sig.GetParameter(1).SetName("right");
    }
  }
}

ScalarFunctionSet OperatorAddFun::GetFunctions() {
  ScalarFunctionSet add("+");
  for (auto& type : LogicalType::Numeric()) {
    // unary add function is a nop, but only exists for numeric types
    add.AddFunction(AddFunction::GetFunction(type));
    // binary add function adds two numbers together
    add.AddFunction(AddFunction::GetFunction(type, type));
  }
  // we can add integers to dates
  add.AddFunction(
    AddFunction::GetFunction(LogicalType::DATE, LogicalType::INTEGER));
  add.AddFunction(
    AddFunction::GetFunction(LogicalType::INTEGER, LogicalType::DATE));
  // we can add intervals together
  add.AddFunction(
    AddFunction::GetFunction(LogicalType::INTERVAL, LogicalType::INTERVAL));
  // we can add intervals to dates/times/timestamps
  add.AddFunction(
    AddFunction::GetFunction(LogicalType::DATE, LogicalType::INTERVAL));
  add.AddFunction(
    AddFunction::GetFunction(LogicalType::INTERVAL, LogicalType::DATE));

  add.AddFunction(
    AddFunction::GetFunction(LogicalType::TIME, LogicalType::INTERVAL));
  add.AddFunction(
    AddFunction::GetFunction(LogicalType::INTERVAL, LogicalType::TIME));

  add.AddFunction(
    AddFunction::GetFunction(LogicalType::TIMESTAMP, LogicalType::INTERVAL));
  add.AddFunction(
    AddFunction::GetFunction(LogicalType::INTERVAL, LogicalType::TIMESTAMP));

  add.AddFunction(
    AddFunction::GetFunction(LogicalType::TIME_TZ, LogicalType::INTERVAL));
  add.AddFunction(
    AddFunction::GetFunction(LogicalType::INTERVAL, LogicalType::TIME_TZ));

  // we can add times to dates
  add.AddFunction(
    AddFunction::GetFunction(LogicalType::TIME, LogicalType::DATE));
  add.AddFunction(
    AddFunction::GetFunction(LogicalType::DATE, LogicalType::TIME));

  // we can add times with time zones (offsets) to dates
  add.AddFunction(
    AddFunction::GetFunction(LogicalType::TIME_TZ, LogicalType::DATE));
  add.AddFunction(
    AddFunction::GetFunction(LogicalType::DATE, LogicalType::TIME_TZ));

  // we can add lists together
  add.AddFunction(ListConcatFun::GetFunction());

  // we can add bignums together
  add.AddFunction(
    AddFunction::GetFunction(LogicalType::BIGNUM, LogicalType::BIGNUM));

  add.ApplyToFunctions(NameOperatorParameters);
  return add;
}

//===--------------------------------------------------------------------===//
// - [subtract]
//===--------------------------------------------------------------------===//
template<>
interval_t NegateOperator::Operation(interval_t input) {
  interval_t result;
  result.months = NegateOperator::Operation<int32_t, int32_t>(input.months);
  result.days = NegateOperator::Operation<int32_t, int32_t>(input.days);
  result.micros = NegateOperator::Operation<int64_t, int64_t>(input.micros);
  return result;
}

struct DecimalNegateBindData : public FunctionData {
  DecimalNegateBindData() : bound_type(LogicalTypeId::INVALID) {}

  std::unique_ptr<FunctionData> Copy() const override {
    auto res = std::make_unique<DecimalNegateBindData>();
    res->bound_type = bound_type;
    return std::move(res);
  }

  bool Equals(const FunctionData& other_p) const override {
    const auto& other = downCast<DecimalNegateBindData>(other_p);
    return other.bound_type == bound_type;
  }

  LogicalTypeId bound_type;
};

static std::unique_ptr<FunctionData> DecimalNegateBind(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();

  auto bind_data = std::make_unique<DecimalNegateBindData>();

  auto& decimal_type = arguments[0]->GetReturnType();
  bound_function.SetFunctionCallback(
    GetOverflowCheckFunction<NegateOperator, IntegerOverflowMode::ERROR>(
      decimal_type.InternalType()));
  decimal_type.Verify();
  bound_function.GetArguments()[0] = decimal_type;
  bound_function.SetReturnType(decimal_type);
  return nullptr;
}

static std::unique_ptr<FunctionData> IntegerNegateBind(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  D_ASSERT(input.GetArguments().size() == 1);

  if (bound_function.GetReturnType().IsIntegral() &&
      IntegerOverflowWraps(input.GetClientContext())) {
    BindWrappingArithmetic(
      bound_function,
      GetOverflowCheckFunction<NegateOperator, IntegerOverflowMode::WRAP>(
        bound_function.GetReturnType().InternalType()));
    return nullptr;
  }

  // only need to promote if the argument is a constant that exactly equals the
  // type's minimum value
  auto constant = input.TryGetConstant(0);
  if (!constant || constant->IsNull()) {
    return nullptr;
  }
  auto& type = bound_function.GetArguments()[0];
  if (*constant != Value::MinimumValue(type)) {
    return nullptr;
  }
  LogicalType promoted_type;
  switch (type.id()) {
    case LogicalTypeId::TINYINT:
      promoted_type = LogicalType::SMALLINT;
      break;
    case LogicalTypeId::SMALLINT:
      promoted_type = LogicalType::INTEGER;
      break;
    case LogicalTypeId::INTEGER:
      promoted_type = LogicalType::BIGINT;
      break;
    case LogicalTypeId::BIGINT:
      promoted_type = LogicalType::HUGEINT;
      break;
    default:
      return nullptr;
  }
  bound_function.GetArguments()[0] = promoted_type;
  bound_function.SetReturnType(promoted_type);
  bound_function.SetFunctionCallback(
    GetOverflowCheckFunction<NegateOperator, IntegerOverflowMode::ERROR>(
      promoted_type.InternalType()));
  return nullptr;
}

ScalarFunction SubtractFunction::GetFunction(const LogicalType& type) {
  if (type.id() == LogicalTypeId::INTERVAL) {
    ScalarFunction func(
      "-", {type}, type,
      ScalarFunction::UnaryFunction<interval_t, interval_t, NegateOperator>);
    func.SetFallible();
    func.SetUnaryArgProperties(ArgProperties().StrictlyDecreasing());
    return func;
  } else if (type.id() == LogicalTypeId::DECIMAL) {
    ScalarFunction func("-", {type}, type, nullptr, DecimalNegateBind);
    func.SetUnaryArgProperties(ArgProperties().StrictlyDecreasing());
    return func;
  } else if (type.id() == LogicalTypeId::BIGNUM) {
    ScalarFunction func("+", {type}, LogicalType::BIGNUM, BignumNegate);
    func.SetUnaryArgProperties(ArgProperties().StrictlyDecreasing());
    return func;
  } else {
    D_ASSERT(type.IsNumeric());
    ScalarFunction func(
      "-", {type}, type,
      type.IsIntegral()
        ? GetOverflowCheckFunction<NegateOperator, IntegerOverflowMode::ERROR>(
            type.InternalType())
        : ScalarFunction::GetScalarUnaryFunction<NegateOperator>(type),
      IntegerNegateBind);
    func.SetFallible();
    func.SetUnaryArgProperties(ArgProperties().StrictlyDecreasing());
    return func;
  }
}

struct DaysBetweenOperator {
  template<typename TA, typename TB, typename TR>
  static TR Operation(TA left, TB right) {
    return TR(left.days) - TR(right.days);
  }
};

static std::unique_ptr<BaseStatistics> PropagateDaysBetweenStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  auto& left = input.child_stats[0];
  auto& right = input.child_stats[1];
  if (!NumericStats::HasMinMax(left) || !NumericStats::HasMinMax(right)) {
    return nullptr;
  }
  const auto left_min = NumericStats::GetMin<date_t>(left);
  const auto left_max = NumericStats::GetMax<date_t>(left);
  const auto right_min = NumericStats::GetMin<date_t>(right);
  const auto right_max = NumericStats::GetMax<date_t>(right);
  if (!left_min.IsFinite() || !left_max.IsFinite() || !right_min.IsFinite() ||
      !right_max.IsFinite()) {
    return nullptr;
  }
  input.expr.FunctionMutable().SetFunctionCallback(
    ScalarFunction::BinaryFunction<date_t, date_t, int64_t,
                                   DaysBetweenOperator>);
  auto result = NumericStats::CreateEmpty(input.expr.GetReturnType());
  NumericStats::SetMin(
    result, DaysBetweenOperator::Operation<date_t, date_t, int64_t>(left_min,
                                                                    right_max));
  NumericStats::SetMax(
    result, DaysBetweenOperator::Operation<date_t, date_t, int64_t>(left_max,
                                                                    right_min));
  result.CombineValidity(left, right);
  return result.ToUnique();
}

static void SubtractDates(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  uint32_t infinite = 0;
  BinaryExecutor::Execute<date_t, date_t, int64_t>(
    args.data[0], args.data[1], result, [&](date_t left, date_t right) {
      infinite |= uint32_t(!left.IsFinite()) | uint32_t(!right.IsFinite());
      return DaysBetweenOperator::Operation<date_t, date_t, int64_t>(left,
                                                                     right);
    });
  if (infinite) {
    ScalarFunction::BinaryFunction<date_t, date_t, int64_t, SubtractOperator>(
      args, state, result);
  }
}

ScalarFunction SubtractFunction::GetFunction(const LogicalType& left_type,
                                             const LogicalType& right_type) {
  if (left_type.IsNumeric() && left_type.id() == right_type.id()) {
    if (left_type.id() == LogicalTypeId::DECIMAL) {
      ScalarFunction function(
        "-", {left_type, right_type}, left_type, nullptr,
        BindDecimalAddSubtract<SubtractOperator, DecimalSubtractOverflowCheck,
                               true>);
      function.SetFallible();
      function.SetSerializeCallback(SerializeDecimalArithmetic);
      function.SetDeserializeCallback(
        DeserializeDecimalArithmetic<SubtractOperator,
                                     DecimalSubtractOverflowCheck>);
      function.SetArgProperties({ArgProperties().StrictlyIncreasing(),
                                 ArgProperties().StrictlyDecreasing()});
      return function;
    } else if (left_type.IsIntegral()) {
      ScalarFunction function(
        "-", {left_type, right_type}, left_type,
        GetOverflowCheckFunction<SubtractOperatorOverflowCheck,
                                 IntegerOverflowMode::ERROR>(
          left_type.InternalType()),
        BindIntegerArithmetic<SubtractOperatorOverflowCheck>,
        PropagateNumericStats<TrySubtractOperator, SubtractPropagateStatistics,
                              SubtractOperator>);
      function.SetFallible();
      function.SetArgProperties({ArgProperties().StrictlyIncreasing(),
                                 ArgProperties().StrictlyDecreasing()});
      return function;

    } else if (left_type.IsFloating()) {
      ScalarFunction function(
        "-", {left_type, right_type}, left_type,
        GetScalarBinaryFunction<SubtractOperator>(left_type.InternalType()));
      function.SetFallible();
      function.SetArgProperties({ArgProperties().StrictlyIncreasing(),
                                 ArgProperties().StrictlyDecreasing()});
      function.SetStatisticsCallback(
        PropagateFloatingStats<SubtractPropagateStatistics, SubtractOperator>);
      return function;
    } else {
      ScalarFunction function(
        "-", {left_type, right_type}, left_type,
        GetScalarBinaryFunction<SubtractOperator>(left_type.InternalType()));
      function.SetFallible();
      function.SetArgProperties({ArgProperties().StrictlyIncreasing(),
                                 ArgProperties().StrictlyDecreasing()});
      return function;
    }
  }

  switch (left_type.id()) {
    case LogicalTypeId::BIGNUM: {
      ScalarFunction function("-", {left_type, right_type}, left_type,
                              BignumSubtract);
      function.SetArgProperties({ArgProperties().StrictlyIncreasing(),
                                 ArgProperties().StrictlyDecreasing()});
      return function;
    }
    case LogicalTypeId::DATE:
      if (right_type.id() == LogicalTypeId::DATE) {
        ScalarFunction function("-", {left_type, right_type},
                                LogicalType::BIGINT, SubtractDates, nullptr,
                                PropagateDaysBetweenStats);
        function.SetFallible();
        function.SetArgProperties({ArgProperties().StrictlyIncreasing(),
                                   ArgProperties().StrictlyDecreasing()});
        return function;

      } else if (right_type.id() == LogicalTypeId::INTEGER) {
        ScalarFunction function(
          "-", {left_type, right_type}, LogicalType::DATE,
          ScalarFunction::BinaryFunction<date_t, int32_t, date_t,
                                         SubtractOperator>);
        function.SetFallible();
        function.SetArgProperties({ArgProperties().StrictlyIncreasing(),
                                   ArgProperties().StrictlyDecreasing()});
        return function;
      } else if (right_type.id() == LogicalTypeId::INTERVAL) {
        ScalarFunction function(
          "-", {left_type, right_type}, LogicalType::TIMESTAMP,
          ScalarFunction::BinaryFunction<date_t, interval_t, timestamp_t,
                                         SubtractOperator>);
        function.SetFallible();
        // Monotonic in DATE only; INTERVAL ordering uses 30-day months but DATE
        // arithmetic uses calendar months so monotonicity in the INTERVAL arg
        // is broken (see OperatorAddFun).
        function.SetArgProperties(
          {ArgProperties().NonDecreasing(), ArgProperties()});
        return function;
      }
      break;
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_TZ:
      if (right_type.id() == left_type.id()) {
        ScalarFunction function(
          "-", {left_type, right_type}, LogicalType::INTERVAL,
          ScalarFunction::BinaryFunction<timestamp_t, timestamp_t, interval_t,
                                         SubtractOperator>);
        function.SetFallible();
        function.SetArgProperties({ArgProperties().StrictlyIncreasing(),
                                   ArgProperties().StrictlyDecreasing()});
        return function;
      } else if (right_type.id() == LogicalTypeId::INTERVAL) {
        ScalarFunction function(
          "-", {left_type, right_type}, LogicalType::TIMESTAMP,
          ScalarFunction::BinaryFunction<timestamp_t, interval_t, timestamp_t,
                                         SubtractOperator>);
        function.SetFallible();
        function.SetArgProperties(
          {ArgProperties().StrictlyIncreasing(), ArgProperties()});
        function.SetBindCallback(BindTimestampShift<1>);
        return function;
      }
      break;
    case LogicalTypeId::INTERVAL:
      if (right_type.id() == LogicalTypeId::INTERVAL) {
        ScalarFunction function(
          "-", {left_type, right_type}, LogicalType::INTERVAL,
          ScalarFunction::BinaryFunction<interval_t, interval_t, interval_t,
                                         SubtractOperator>);
        function.SetFallible();
        function.SetArgProperties({ArgProperties().StrictlyIncreasing(),
                                   ArgProperties().StrictlyDecreasing()});
        return function;
      }
      break;
    case LogicalTypeId::TIME:
      if (right_type.id() == left_type.id()) {
        ScalarFunction function(
          "-", {left_type, right_type}, LogicalType::INTERVAL,
          ScalarFunction::BinaryFunction<dtime_t, dtime_t, interval_t,
                                         SubtractOperator>);
        function.SetArgProperties({ArgProperties().StrictlyIncreasing(),
                                   ArgProperties().StrictlyDecreasing()});
        return function;
      } else if (right_type.id() == LogicalTypeId::INTERVAL) {
        ScalarFunction function(
          "-", {left_type, right_type}, LogicalType::TIME,
          ScalarFunction::BinaryFunction<dtime_t, interval_t, dtime_t,
                                         SubtractTimeOperator>);
        function.SetFallible();
        // TIME - INTERVAL wraps modulo 24h (e.g. 04:00 - INTERVAL '5 hours' =
        // 23:00), so monotonicity in either argument does not hold.
        return function;
      }
      break;
    case LogicalTypeId::TIME_TZ:
      if (right_type.id() == LogicalTypeId::INTERVAL) {
        ScalarFunction function(
          "-", {left_type, right_type}, LogicalType::TIME_TZ,
          ScalarFunction::BinaryFunction<dtime_tz_t, interval_t, dtime_tz_t,
                                         SubtractTimeOperator>);
        function.SetFallible();
        // TIME_TZ - INTERVAL wraps modulo 24h, same reasoning as TIME above.
        return function;
      }
      break;
    default:
      break;
  }
  // LCOV_EXCL_START
  throw NotImplementedException("SubtractFun for types %s, %s",
                                magic_enum::enum_name(left_type.id()),
                                magic_enum::enum_name(right_type.id()));
  // LCOV_EXCL_STOP
}

ScalarFunctionSet OperatorSubtractFun::GetFunctions() {
  ScalarFunctionSet subtract("-");
  for (auto& type : LogicalType::Numeric()) {
    // unary subtract function, negates the input (i.e. multiplies by -1)
    subtract.AddFunction(SubtractFunction::GetFunction(type));
    // binary subtract function "a - b", subtracts b from a
    subtract.AddFunction(SubtractFunction::GetFunction(type, type));
  }
  subtract.AddFunction(SubtractFunction::GetFunction(LogicalType::BIGNUM));
  subtract.AddFunction(
    SubtractFunction::GetFunction(LogicalType::BIGNUM, LogicalType::BIGNUM));
  // we can subtract dates from each other
  subtract.AddFunction(
    SubtractFunction::GetFunction(LogicalType::DATE, LogicalType::DATE));
  // we can subtract integers from dates
  subtract.AddFunction(
    SubtractFunction::GetFunction(LogicalType::DATE, LogicalType::INTEGER));
  // we can subtract timestamps from each other
  subtract.AddFunction(SubtractFunction::GetFunction(LogicalType::TIMESTAMP,
                                                     LogicalType::TIMESTAMP));
  subtract.AddFunction(SubtractFunction::GetFunction(
    LogicalType::TIMESTAMP_TZ, LogicalType::TIMESTAMP_TZ));
  // we can subtract intervals from each other
  subtract.AddFunction(SubtractFunction::GetFunction(LogicalType::INTERVAL,
                                                     LogicalType::INTERVAL));
  // we can subtract intervals from dates/times/timestamps, but not the other
  // way around
  subtract.AddFunction(
    SubtractFunction::GetFunction(LogicalType::DATE, LogicalType::INTERVAL));
  subtract.AddFunction(
    SubtractFunction::GetFunction(LogicalType::TIME, LogicalType::INTERVAL));
  subtract.AddFunction(
    SubtractFunction::GetFunction(LogicalType::TIME, LogicalType::TIME));
  subtract.AddFunction(SubtractFunction::GetFunction(LogicalType::TIMESTAMP,
                                                     LogicalType::INTERVAL));
  subtract.AddFunction(
    SubtractFunction::GetFunction(LogicalType::TIME_TZ, LogicalType::INTERVAL));
  // we can negate intervals
  subtract.AddFunction(SubtractFunction::GetFunction(LogicalType::INTERVAL));

  subtract.ApplyToFunctions(NameOperatorParameters);
  return subtract;
}

//===--------------------------------------------------------------------===//
// * [multiply]
//===--------------------------------------------------------------------===//
namespace {

struct MultiplyPropagateStatistics {
  template<typename T, typename OP>
  static bool Operation(const LogicalType& type, BaseStatistics& lstats,
                        BaseStatistics& rstats, Value& new_min,
                        Value& new_max) {
    // statistics propagation on the multiplication is slightly less
    // straightforward because of negative numbers the new min/max depend on the
    // signs of the input types if both are positive the result is [lmin *
    // rmin][lmax * rmax] if lmin/lmax are negative the result is [lmin *
    // rmax][lmax * rmin] etc rather than doing all this switcheroo we just
    // multiply all combinations of lmin/lmax with rmin/rmax and check what the
    // minimum/maximum value is
    T lvals[]{NumericStats::GetMin<T>(lstats), NumericStats::GetMax<T>(lstats)};
    T rvals[]{NumericStats::GetMin<T>(rstats), NumericStats::GetMax<T>(rstats)};
    T min = NumericLimits<T>::Maximum();
    T max = NumericLimits<T>::Minimum();
    // multiplications
    for (idx_t l = 0; l < 2; l++) {
      for (idx_t r = 0; r < 2; r++) {
        T result;
        if (!OP::Operation(lvals[l], rvals[r], result)) {
          // potential overflow
          return true;
        }
        if (result < min) {
          min = result;
        }
        if (result > max) {
          max = result;
        }
      }
    }
    new_min = NumericStatsValue(type, min);
    new_max = NumericStatsValue(type, max);
    return false;
  }
};

std::unique_ptr<FunctionData> BindDecimalMultiply(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();

  auto bind_data = std::make_unique<DecimalArithmeticBindData>();

  uint8_t result_width = 0, result_scale = 0;
  uint8_t max_width = 0;
  for (idx_t i = 0; i < arguments.size(); i++) {
    if (arguments[i]->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
      continue;
    }
    uint8_t width, scale;
    auto can_convert =
      arguments[i]->GetReturnType().GetDecimalProperties(width, scale);
    if (!can_convert) {
      throw InternalException("Could not convert type %s to a decimal?",
                              arguments[i]->GetReturnType().ToString());
    }
    max_width = std::max<uint8_t>(width, max_width);
    result_width += width;
    result_scale += scale;
  }
  D_ASSERT(max_width > 0);
  if (result_scale > Decimal::MAX_WIDTH_DECIMAL) {
    throw OutOfRangeException(
      "Needed scale %d to accurately represent the multiplication result, but "
      "this is out of range of the "
      "DECIMAL type. Max scale is %d; could not perform an accurate "
      "multiplication. Either add a cast to DOUBLE, "
      "or add an explicit cast to a decimal with a lower scale.",
      result_scale, Decimal::MAX_WIDTH_DECIMAL);
  }
  if (result_width > Decimal::MAX_WIDTH_INT64 &&
      max_width <= Decimal::MAX_WIDTH_INT64 &&
      result_scale < Decimal::MAX_WIDTH_INT64) {
    bind_data->check_overflow = true;
    result_width = Decimal::MAX_WIDTH_INT64;
  }
  if (result_width > Decimal::MAX_WIDTH_DECIMAL) {
    bind_data->check_overflow = true;
    result_width = Decimal::MAX_WIDTH_DECIMAL;
  }
  LogicalType result_type = LogicalType::DECIMAL(result_width, result_scale);
  // since our scale is the summation of our input scales, we do not need to
  // cast to the result scale however, we might need to cast to the correct
  // internal type
  for (idx_t i = 0; i < arguments.size(); i++) {
    auto& argument_type = arguments[i]->GetReturnType();
    if (argument_type.InternalType() == result_type.InternalType()) {
      bound_function.GetArguments()[i] = argument_type;
    } else {
      uint8_t width, scale;
      if (!argument_type.GetDecimalProperties(width, scale)) {
        scale = 0;
      }

      bound_function.GetArguments()[i] =
        LogicalType::DECIMAL(result_width, scale);
    }
  }
  result_type.Verify();
  bound_function.SetReturnType(result_type);
  // now select the physical function to execute
  if (bind_data->check_overflow) {
    bound_function.SetFunctionCallback(
      GetScalarBinaryFunction<DecimalMultiplyOverflowCheck>(
        result_type.InternalType()));
  } else {
    bound_function.SetFunctionCallback(
      GetScalarBinaryFunction<MultiplyOperator>(result_type.InternalType()));
  }
  bound_function.SetStatisticsCallback(
    PropagateNumericStats<TryDecimalMultiply, MultiplyPropagateStatistics,
                          MultiplyOperator>);
  return std::move(bind_data);
}

}  // namespace

ScalarFunctionSet OperatorMultiplyFun::GetFunctions() {
  ScalarFunctionSet multiply("*");
  for (auto& type : LogicalType::Numeric()) {
    if (type.id() == LogicalTypeId::DECIMAL) {
      ScalarFunction function({type, type}, type, nullptr, BindDecimalMultiply);
      function.SetSerializeCallback(SerializeDecimalArithmetic);
      function.SetDeserializeCallback(
        DeserializeDecimalArithmetic<MultiplyOperator,
                                     DecimalMultiplyOverflowCheck>);
      multiply.AddFunction(function);
    } else if (TypeIsIntegral(type.InternalType())) {
      multiply.AddFunction(ScalarFunction(
        {type, type}, type,
        GetOverflowCheckFunction<MultiplyOperatorOverflowCheck,
                                 IntegerOverflowMode::ERROR>(
          type.InternalType()),
        BindIntegerArithmetic<MultiplyOperatorOverflowCheck>,
        PropagateNumericStats<TryMultiplyOperator, MultiplyPropagateStatistics,
                              MultiplyOperator>));
    } else if (type.IsFloating()) {
      multiply.AddFunction(ScalarFunction(
        {type, type}, type,
        GetScalarBinaryFunction<MultiplyOperator>(type.InternalType()), nullptr,
        PropagateFloatingStats<MultiplyPropagateStatistics, MultiplyOperator>));
    } else {
      multiply.AddFunction(ScalarFunction(
        {type, type}, type,
        GetScalarBinaryFunction<MultiplyOperator>(type.InternalType())));
    }
  }
  multiply.AddFunction(ScalarFunction(
    {LogicalType::INTERVAL, LogicalType::DOUBLE}, LogicalType::INTERVAL,
    ScalarFunction::BinaryFunction<interval_t, double, interval_t,
                                   MultiplyOperator>));
  multiply.AddFunction(ScalarFunction(
    {LogicalType::DOUBLE, LogicalType::INTERVAL}, LogicalType::INTERVAL,
    ScalarFunction::BinaryFunction<double, interval_t, interval_t,
                                   MultiplyOperator>));
  multiply.AddFunction(ScalarFunction(
    {LogicalType::BIGINT, LogicalType::INTERVAL}, LogicalType::INTERVAL,
    ScalarFunction::BinaryFunction<int64_t, interval_t, interval_t,
                                   MultiplyOperator>));
  multiply.AddFunction(ScalarFunction(
    {LogicalType::INTERVAL, LogicalType::BIGINT}, LogicalType::INTERVAL,
    ScalarFunction::BinaryFunction<interval_t, int64_t, interval_t,
                                   MultiplyOperator>));
  multiply.SetFallible();

  multiply.ApplyToFunctions(NameOperatorParameters);
  return multiply;
}

//===--------------------------------------------------------------------===//
// / [divide]
//===--------------------------------------------------------------------===//
template<>
float DivideOperator::Operation(float left, float right) {
  auto result = left / right;
  return result;
}

template<>
double DivideOperator::Operation(double left, double right) {
  auto result = left / right;
  return result;
}

template<>
hugeint_t DivideOperator::Operation(hugeint_t left, hugeint_t right) {
  if (right.lower == 0 && right.upper == 0) {
    throw InternalException("Hugeint division by zero!");
  }
  return left / right;
}

template<>
interval_t DivideOperator::Operation(interval_t left, double right) {
  interval_t result;
  if (!TryDivideInterval(left, right, result)) {
    throw OutOfRangeException("Overflow in INTERVAL division");
  }

  return result;
}

namespace {

[[noreturn, gnu::noinline]] void ThrowDivisionByZero(ExpressionState& state) {
  throw Exception(
    ExceptionType::DIVIDE_BY_ZERO,
    absl::StrCat("Division by zero in expression ", state.expr.ToString(),
                 ". Use TRY(...) to return NULL for this expression."));
}

[[noreturn, gnu::noinline]] void ThrowDivisionOverflow(int64_t left,
                                                       int64_t right) {
  throw OutOfRangeException("Overflow in division of %d / %d", left, right);
}

[[noreturn, gnu::noinline]] void ThrowDivisionOverflow(hugeint_t left,
                                                       hugeint_t right) {
  throw OutOfRangeException("Overflow in division of %s / %s", left.ToString(),
                            right.ToString());
}

struct BinaryNumericDivideWrapper {
  template<typename FUNC, typename OP, typename LEFT_TYPE, typename RIGHT_TYPE,
           typename RESULT_TYPE>
  static inline RESULT_TYPE Operation(FUNC fun, LEFT_TYPE left,
                                      RIGHT_TYPE right, ValidityMask& mask,
                                      idx_t idx) {
    if (left == NumericLimits<LEFT_TYPE>::Minimum() && right == -1) {
      if constexpr (std::is_same_v<OP, ModuloOperator>) {
        return 0;
      } else {
        ThrowDivisionOverflow(int64_t(left), int64_t(right));
      }
    } else if (right == 0) {
      ThrowDivisionByZero(fun.get());
    } else {
      return OP::template Operation<LEFT_TYPE, RIGHT_TYPE, RESULT_TYPE>(left,
                                                                        right);
    }
  }

  static bool AddsNulls() { return false; }
};

struct BinaryZeroCheckWrapper {
  template<typename FUNC, typename OP, typename LEFT_TYPE, typename RIGHT_TYPE,
           typename RESULT_TYPE>
  static inline RESULT_TYPE Operation(FUNC fun, LEFT_TYPE left,
                                      RIGHT_TYPE right, ValidityMask& mask,
                                      idx_t idx) {
    if (right == 0) {
      if constexpr (std::is_floating_point_v<LEFT_TYPE>) {
        if (Value::IsNan(left)) {
          return OP::template Operation<LEFT_TYPE, RIGHT_TYPE, RESULT_TYPE>(
            left, right);
        }
      }
      ThrowDivisionByZero(fun.get());
    } else {
      return OP::template Operation<LEFT_TYPE, RIGHT_TYPE, RESULT_TYPE>(left,
                                                                        right);
    }
  }

  static bool AddsNulls() { return false; }
};

struct BinaryNumericDivideHugeintWrapper {
  template<typename FUNC, typename OP, typename LEFT_TYPE, typename RIGHT_TYPE,
           typename RESULT_TYPE>
  static inline RESULT_TYPE Operation(FUNC fun, LEFT_TYPE left,
                                      RIGHT_TYPE right, ValidityMask& mask,
                                      idx_t idx) {
    if (left == NumericLimits<LEFT_TYPE>::Minimum() && right == -1) {
      if constexpr (std::is_same_v<OP, ModuloOperator>) {
        return RESULT_TYPE(0);
      } else {
        ThrowDivisionOverflow(left, right);
      }
    } else if (right == 0) {
      ThrowDivisionByZero(fun.get());
    } else {
      return OP::template Operation<LEFT_TYPE, RIGHT_TYPE, RESULT_TYPE>(left,
                                                                        right);
    }
  }

  static bool AddsNulls() { return false; }
};

template<typename TA, typename TB, typename TC, typename OP, typename ZWRAPPER>
void BinaryScalarFunctionZeroCheck(DataChunk& input, ExpressionState& state,
                                   Vector& result) {
  BinaryExecutor::ExecuteWithWrapper<TA, TB, TC, OP, ZWRAPPER>(
    input.data[0], input.data[1], result, input.size(),
    std::reference_wrapper<ExpressionState>(state));
}

template<typename T, typename OP>
void BinaryFloatingPointZeroCheck(DataChunk& input, ExpressionState& state,
                                  Vector& result) {
  bool zero = false;
  BinaryExecutor::Execute<T, T, T>(
    input.data[0], input.data[1], result, input.size(), [&](T left, T right) {
      zero |= right == 0;
      return OP::template Operation<T, T, T>(left, right);
    });
  if (zero) {
    BinaryScalarFunctionZeroCheck<T, T, T, OP, BinaryZeroCheckWrapper>(
      input, state, result);
  }
}

template<typename OP>
scalar_function_t GetBinaryFunctionZeroCheck(PhysicalType type) {
  switch (type) {
    case PhysicalType::INT8:
      return BinaryScalarFunctionZeroCheck<int8_t, int8_t, int8_t, OP,
                                           BinaryNumericDivideWrapper>;
    case PhysicalType::INT16:
      return BinaryScalarFunctionZeroCheck<int16_t, int16_t, int16_t, OP,
                                           BinaryNumericDivideWrapper>;
    case PhysicalType::INT32:
      return BinaryScalarFunctionZeroCheck<int32_t, int32_t, int32_t, OP,
                                           BinaryNumericDivideWrapper>;
    case PhysicalType::INT64:
      return BinaryScalarFunctionZeroCheck<int64_t, int64_t, int64_t, OP,
                                           BinaryNumericDivideWrapper>;
    case PhysicalType::UINT8:
      return BinaryScalarFunctionZeroCheck<uint8_t, uint8_t, uint8_t, OP,
                                           BinaryZeroCheckWrapper>;
    case PhysicalType::UINT16:
      return BinaryScalarFunctionZeroCheck<uint16_t, uint16_t, uint16_t, OP,
                                           BinaryZeroCheckWrapper>;
    case PhysicalType::UINT32:
      return BinaryScalarFunctionZeroCheck<uint32_t, uint32_t, uint32_t, OP,
                                           BinaryZeroCheckWrapper>;
    case PhysicalType::UINT64:
      return BinaryScalarFunctionZeroCheck<uint64_t, uint64_t, uint64_t, OP,
                                           BinaryZeroCheckWrapper>;
    case PhysicalType::INT128:
      return BinaryScalarFunctionZeroCheck<hugeint_t, hugeint_t, hugeint_t, OP,
                                           BinaryNumericDivideHugeintWrapper>;
    case PhysicalType::UINT128:
      return BinaryScalarFunctionZeroCheck<uhugeint_t, uhugeint_t, uhugeint_t,
                                           OP, BinaryZeroCheckWrapper>;
    case PhysicalType::FLOAT:
      return BinaryFloatingPointZeroCheck<float, OP>;
    case PhysicalType::DOUBLE:
      return BinaryFloatingPointZeroCheck<double, OP>;
    default:
      throw NotImplementedException(
        "Unimplemented type for GetBinaryFunctionZeroCheck");
  }
}

std::optional<Value> TryGetDivisor(const BindScalarFunctionInput& input) {
  const auto& divisor = *input.GetArguments()[1];
  if (divisor.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
      divisor.GetReturnType().IsIntegral()) {
    return downCast<BoundConstantExpression>(divisor).GetValue();
  }
  return input.TryGetConstant(1);
}

template<typename OP>
void SetDivisionErrorMode(BindScalarFunctionInput& input) {
  const auto divisor = TryGetDivisor(input);
  if (!divisor || divisor->IsNull()) {
    return;
  }
  auto& function = input.GetBoundFunction();
  const auto& type = function.GetArguments()[1];
  const auto value = divisor->GetValue<double>();
  if (value == 0 || (std::is_same_v<OP, DivideOperator> && value == -1 &&
                     type.IsIntegral() && type.IsSigned())) {
    return;
  }
  function.SetErrorMode(FunctionErrors::CANNOT_ERROR);
}

template<typename OP>
std::unique_ptr<FunctionData> BindDivisionByZero(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  bound_function.SetFunctionCallback(GetBinaryFunctionZeroCheck<OP>(
    bound_function.GetReturnType().InternalType()));
  SetDivisionErrorMode<OP>(input);
  return nullptr;
}

std::unique_ptr<FunctionData> BindIntervalDivide(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  bound_function.SetFunctionCallback(
    BinaryScalarFunctionZeroCheck<interval_t, double, interval_t,
                                  DivideOperator, BinaryZeroCheckWrapper>);
  return nullptr;
}

template<typename OP>
std::unique_ptr<FunctionData> BindBinaryFloatingPoint(
  BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& bound_function = input.GetBoundFunction();

  if (Settings::Get<IeeeFloatingPointOpsSetting>(context)) {
    bound_function.SetFunctionCallback(GetScalarBinaryFunction<OP>(
      bound_function.GetReturnType().InternalType()));
    bound_function.SetErrorMode(FunctionErrors::CANNOT_ERROR);
  } else {
    bound_function.SetFunctionCallback(GetBinaryFunctionZeroCheck<OP>(
      bound_function.GetReturnType().InternalType()));
    SetDivisionErrorMode<OP>(input);
  }
  return nullptr;
}

struct DividePropagateStatistics {
  template<typename T, typename OP>
  static bool Operation(const LogicalType& type, BaseStatistics& lstats,
                        BaseStatistics& rstats, Value& new_min,
                        Value& new_max) {
    D_ASSERT(NumericStats::HasMinMax(lstats) &&
             NumericStats::HasMinMax(rstats));
    // A divisor range that contains zero produces NULLs, and the result grows
    // without bound as the divisor approaches zero - no statistics can be
    // derived
    if (NumericStats::GetMin<T>(rstats) <= T(0) &&
        NumericStats::GetMax<T>(rstats) >= T(0)) {
      return true;
    }
    // The extremes depend on the signs of the inputs: evaluate all combinations
    // of the bounds and take the minimum/maximum
    T lvals[]{NumericStats::GetMin<T>(lstats), NumericStats::GetMax<T>(lstats)};
    T rvals[]{NumericStats::GetMin<T>(rstats), NumericStats::GetMax<T>(rstats)};
    T min = NumericLimits<T>::Maximum();
    T max = NumericLimits<T>::Minimum();
    for (idx_t l = 0; l < 2; l++) {
      for (idx_t r = 0; r < 2; r++) {
        T result;
        if (!OP::Operation(lvals[l], rvals[r], result)) {
          return true;
        }
        if (result < min) {
          min = result;
        }
        if (result > max) {
          max = result;
        }
      }
    }
    new_min = NumericStatsValue(type, min);
    new_max = NumericStatsValue(type, max);
    return false;
  }
};

// When propagation fails the divisor range may contain zero, and division by
// zero either raises or (with error_on_division_by_zero=false) produces NULLs
// that the inputs do not have: return no statistics instead of the
// validity-only statistics that PropagateNumericStats falls back to.
template<typename OP, typename PROPAGATE, typename BASEOP>
std::unique_ptr<BaseStatistics> PropagateIntegerDivisionStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  auto stats = PropagateNumericStats<OP, PROPAGATE, BASEOP>(context, input);
  if (stats && !NumericStats::HasMinMax(*stats)) {
    return nullptr;
  }
  return stats;
}

std::unique_ptr<BaseStatistics> PropagateIntegerDivideStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  return PropagateIntegerDivisionStats<
    TryDivideOperator, DividePropagateStatistics, DivideOperator>(context,
                                                                  input);
}

bool TryModuloRange(hugeint_t lmin, hugeint_t lmax, hugeint_t rmin,
                    hugeint_t rmax, hugeint_t type_min, hugeint_t& min,
                    hugeint_t& max) {
  const hugeint_t zero(0);
  if (rmin <= zero && rmax >= zero) {
    return false;
  }
  if (rmax == hugeint_t(-1) && lmin == type_min) {
    return false;
  }
  const hugeint_t bound =
    rmin > zero ? rmax - hugeint_t(1) : -(rmin + hugeint_t(1));
  min = lmin < zero ? std::max<hugeint_t>(lmin, -bound) : zero;
  max = lmax > zero ? std::min<hugeint_t>(lmax, bound) : zero;
  return true;
}

struct ModuloPropagateStatistics {
  template<typename T>
  static hugeint_t Widen(T value) {
    if constexpr (std::is_same_v<T, hugeint_t>) {
      return value;
    } else {
      return Hugeint::Convert(value);
    }
  }

  template<typename T, typename OP>
  static bool Operation(const LogicalType& type, BaseStatistics& lstats,
                        BaseStatistics& rstats, Value& new_min,
                        Value& new_max) {
    D_ASSERT(NumericStats::HasMinMax(lstats) &&
             NumericStats::HasMinMax(rstats));
    if constexpr (std::is_same_v<T, uhugeint_t>) {
      return true;
    } else {
      hugeint_t min(0);
      hugeint_t max(0);
      if (!TryModuloRange(Widen(NumericStats::GetMin<T>(lstats)),
                          Widen(NumericStats::GetMax<T>(lstats)),
                          Widen(NumericStats::GetMin<T>(rstats)),
                          Widen(NumericStats::GetMax<T>(rstats)),
                          Widen(NumericLimits<T>::Minimum()), min, max)) {
        return true;
      }
      new_min = NumericStatsValue(type, Hugeint::Cast<T>(min));
      new_max = NumericStatsValue(type, Hugeint::Cast<T>(max));
      return false;
    }
  }
};

std::unique_ptr<BaseStatistics> PropagateIntegerModuloStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  return PropagateIntegerDivisionStats<
    ModuloOperator, ModuloPropagateStatistics, ModuloOperator>(context, input);
}

}  // namespace
ScalarFunctionSet OperatorFloatDivideFun::GetFunctions() {
  ScalarFunctionSet fp_divide("/");
  fp_divide.AddFunction(ScalarFunction(
    {LogicalType::FLOAT, LogicalType::FLOAT}, LogicalType::FLOAT, nullptr,
    BindBinaryFloatingPoint<DivideOperator>,
    PropagateFloatingStats<DividePropagateStatistics, DivideOperator>));
  fp_divide.AddFunction(ScalarFunction(
    {LogicalType::DOUBLE, LogicalType::DOUBLE}, LogicalType::DOUBLE, nullptr,
    BindBinaryFloatingPoint<DivideOperator>,
    PropagateFloatingStats<DividePropagateStatistics, DivideOperator>));
  fp_divide.AddFunction(
    ScalarFunction({LogicalType::INTERVAL, LogicalType::DOUBLE},
                   LogicalType::INTERVAL, nullptr, BindIntervalDivide));
  fp_divide.SetFallible();
  fp_divide.ApplyToFunctions(NameOperatorParameters);
  return fp_divide;
}

ScalarFunctionSet OperatorIntegerDivideFun::GetFunctions() {
  ScalarFunctionSet full_divide("//");
  for (auto& type : LogicalType::Numeric()) {
    if (type.id() == LogicalTypeId::DECIMAL) {
      continue;
    } else if (TypeIsIntegral(type.InternalType())) {
      full_divide.AddFunction(ScalarFunction({type, type}, type, nullptr,
                                             BindDivisionByZero<DivideOperator>,
                                             PropagateIntegerDivideStats));
    } else if (type.id() == LogicalTypeId::FLOAT ||
               type.id() == LogicalTypeId::DOUBLE) {
      full_divide.AddFunction(ScalarFunction(
        {type, type}, type, nullptr, BindBinaryFloatingPoint<DivideOperator>));
    } else {
      full_divide.AddFunction(ScalarFunction(
        {type, type}, type, nullptr, BindDivisionByZero<DivideOperator>));
    }
  }
  // integer_division rewrites every `/` to `//`, including the ones whose
  // operands are not numeric at all, so `//` has to resolve everything `/`
  // resolves.
  full_divide.AddFunction(
    ScalarFunction({LogicalType::INTERVAL, LogicalType::DOUBLE},
                   LogicalType::INTERVAL, nullptr, BindIntervalDivide));
  full_divide.SetFallible();
  full_divide.ApplyToFunctions(NameOperatorParameters);
  return full_divide;
}

//===--------------------------------------------------------------------===//
// % [modulo]
//===--------------------------------------------------------------------===//
template<typename OP>
static std::unique_ptr<FunctionData> BindDecimalModulo(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto bind_data = BindDecimalArithmetic<true>(input);
  // now select the physical function to execute
  if (bind_data->check_overflow) {
    // fallback to DOUBLE if the decimal type is not guaranteed to fit within
    // the max decimal width
    for (auto& arg : bound_function.GetArguments()) {
      arg = LogicalType::DOUBLE;
    }
    bound_function.SetReturnType(LogicalType::DOUBLE);
  }
  auto& result_type = bound_function.GetReturnType();
  bound_function.SetFunctionCallback(
    GetBinaryFunctionZeroCheck<OP>(result_type.InternalType()));
  SetDivisionErrorMode<OP>(input);
  return std::move(bind_data);
}

template<>
float ModuloOperator::Operation(float left, float right) {
  auto result = std::fmod(left, right);
  return result;
}

template<>
double ModuloOperator::Operation(double left, double right) {
  auto result = std::fmod(left, right);
  return result;
}

template<>
hugeint_t ModuloOperator::Operation(hugeint_t left, hugeint_t right) {
  if (right.lower == 0 && right.upper == 0) {
    throw InternalException("Hugeint division by zero!");
  }
  return left % right;
}

ScalarFunctionSet OperatorModuloFun::GetFunctions() {
  ScalarFunctionSet modulo("%");
  for (auto& type : LogicalType::Numeric()) {
    if (type.id() == LogicalTypeId::FLOAT ||
        type.id() == LogicalTypeId::DOUBLE) {
      modulo.AddFunction(ScalarFunction(
        {type, type}, type, nullptr, BindBinaryFloatingPoint<ModuloOperator>));
    } else if (type.id() == LogicalTypeId::DECIMAL) {
      modulo.AddFunction(ScalarFunction({type, type}, type, nullptr,
                                        BindDecimalModulo<ModuloOperator>));
    } else {
      modulo.AddFunction(ScalarFunction({type, type}, type, nullptr,
                                        BindDivisionByZero<ModuloOperator>,
                                        PropagateIntegerModuloStats));
    }
  }
  modulo.SetFallible();

  modulo.ApplyToFunctions(NameOperatorParameters);
  return modulo;
}

struct FlooredModuloOperator {
  template<typename TA, typename TB, typename TR>
  static TR Operation(TA left, TB right) {
    const TR remainder = std::fmod(left, right);
    if (remainder == 0) {
      return 0;
    }
    return std::signbit(remainder) == std::signbit(right) ? remainder
                                                          : remainder + right;
  }
};

template<typename T>
static std::unique_ptr<FunctionData> BindFmod(BindScalarFunctionInput& input) {
  input.GetBoundFunction().SetFunctionCallback(
    Settings::Get<IeeeFloatingPointOpsSetting>(input.GetClientContext())
      ? ScalarFunction::BinaryFunction<T, T, T, FlooredModuloOperator>
      : BinaryFloatingPointZeroCheck<T, FlooredModuloOperator>);
  return nullptr;
}

ScalarFunctionSet FmodFun::GetFunctions() {
  ScalarFunctionSet fmod{Name};
  const auto add = [&](const LogicalType& type, bind_scalar_function_t bind) {
    ScalarFunction function{{}, type, nullptr, bind};
    function.GetSignature().AddParameter("x", type).AddParameter("y", type);
    fmod.AddFunction(std::move(function));
  };
  add(LogicalType::FLOAT, BindFmod<float>);
  add(LogicalType::DOUBLE, BindFmod<double>);
  fmod.SetFallible();
  return fmod;
}

//===--------------------------------------------------------------------===//
// Linear Interpolation
//===--------------------------------------------------------------------===//

template<>
double InterpolateOperator::Operation(const double& lo, const double d,
                                      const double& hi) {
  return lo * (1.0 - d) + hi * d;
}

template<typename T>
static T InterpolateExactly(const T lo, const double d, const T hi) {
  if (d <= 0 || d >= 1) {
    return d <= 0 ? lo : hi;
  }
  constexpr int DIGITS = std::numeric_limits<double>::digits;
  const auto delta = __int128(hi) - lo;
  __int128 whole;
  bool has_fraction;
  if (InterpolateOperator::FitsDouble(delta)) {
    const auto offset = static_cast<double>(delta) * d;
    const auto rounded_down = std::floor(offset);
    whole = static_cast<__int128>(rounded_down);
    has_fraction = rounded_down != offset;
  } else {
    int exponent;
    const auto mantissa =
      static_cast<int64_t>(std::ldexp(std::frexp(d, &exponent), DIGITS));
    const auto shift = std::min(DIGITS - exponent, 127);
    const auto product = delta * mantissa;
    whole = product >> shift;
    has_fraction = (whole << shift) != product;
  }
  const auto sum = lo + whole;
  return static_cast<T>(sum + (sum < 0 && has_fraction));
}

int64_t InterpolateOperator::InterpolateLarge(int64_t lo, double d,
                                              int64_t hi) {
  return InterpolateExactly(lo, d, hi);
}

uint64_t InterpolateOperator::InterpolateLarge(uint64_t lo, double d,
                                               uint64_t hi) {
  return InterpolateExactly(lo, d, hi);
}

static int64_t InterpolateInstants(const int64_t lo, const double d,
                                   const int64_t hi) {
  int64_t near;
  if (TrySubtractOperator::Operation(hi, lo, near) &&
      InterpolateOperator::FitsDouble(near)) [[likely]] {
    return lo + std::llround(static_cast<double>(near) * d);
  }
  const auto delta = __int128(hi) - lo;
  const auto offset =
    static_cast<__int128>(std::round(static_cast<double>(delta) * d));
  return static_cast<int64_t>(lo + std::clamp(offset,
                                              std::min<__int128>(delta, 0),
                                              std::max<__int128>(delta, 0)));
}

template<>
dtime_t InterpolateOperator::Operation(const dtime_t& lo, const double d,
                                       const dtime_t& hi) {
  return dtime_t(InterpolateInstants(lo.value, d, hi.value));
}

template<>
dtime_tz_t InterpolateOperator::Operation(const dtime_tz_t& lo, const double d,
                                          const dtime_tz_t& hi) {
  if (lo == hi) {
    return lo;
  }
  return Time::FromUTCMicros(
    Operation(dtime_t(lo.utc_micros()), d, dtime_t(hi.utc_micros())).value);
}

template<>
timestamp_t InterpolateOperator::Operation(const timestamp_t& lo,
                                           const double d,
                                           const timestamp_t& hi) {
  if (!lo.IsFinite() || !hi.IsFinite()) [[unlikely]] {
    if (lo != hi && !lo.IsFinite() && !hi.IsFinite()) {
      throw ConversionException(
        "Cannot interpolate between -infinity and infinity");
    }
    return lo.IsFinite() ? hi : lo;
  }
  return timestamp_t(InterpolateInstants(lo.value, d, hi.value));
}

template<>
hugeint_t InterpolateOperator::Operation(const hugeint_t& lo, const double d,
                                         const hugeint_t& hi) {
  if (d >= 1) {
    return hi;
  }
  hugeint_t delta = hi;
  if (Hugeint::TrySubtractInPlace(delta, lo)) {
    const auto offset = Hugeint::Convert(Hugeint::Cast<double>(delta) * d);
    return lo + std::clamp(offset, std::min(delta, hugeint_t(0)),
                           std::max(delta, hugeint_t(0)));
  }

  // if delta overflows, we fall back to original subtraction to avoid UB
  // only happens when lo and hi are so apart that their difference can't be
  // stored in a hugeint
  return Hugeint::Convert(
    Operation(Hugeint::Cast<double>(lo), d, Hugeint::Cast<double>(hi)));
}

static interval_t MultiplyByDouble(const interval_t& i,
                                   const double& d) {  // NOLINT
  D_ASSERT(d >= 0 && d <= 1);
  return Interval::FromMicro(
    std::llround(static_cast<double>(Interval::GetMicro(i)) * d));
}

inline interval_t operator+(const interval_t& lhs, const interval_t& rhs) {
  return Interval::FromMicro(Interval::GetMicro(lhs) + Interval::GetMicro(rhs));
}

inline interval_t operator-(const interval_t& lhs, const interval_t& rhs) {
  return Interval::FromMicro(Interval::GetMicro(lhs) - Interval::GetMicro(rhs));
}

template<>
interval_t InterpolateOperator::Operation(const interval_t& lo, const double d,
                                          const interval_t& hi) {
  const interval_t delta = hi - lo;
  return lo + MultiplyByDouble(delta, d);
}

}  // namespace duckdb
