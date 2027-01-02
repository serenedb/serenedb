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
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "server/function/scalar/date/interval_batch.hpp"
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
static scalar_function_t GetScalarBinaryFunction(PhysicalType type) {
  return irs::Resolve<NumericTypes>(type, [&]<typename T> {
    return &ScalarFunction::BinaryFunction<T, T, T, OP>;
  });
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

//! The result grows with the left input, and with the right one unless 'FALLS'
template<bool FALLS>
struct MonotonePropagateStatistics {
  template<typename T, typename OP>
  static bool Operation(const LogicalType& type, BaseStatistics& lstats,
                        BaseStatistics& rstats, Value& new_min,
                        Value& new_max) {
    auto rmin = NumericStats::GetMin<T>(rstats);
    auto rmax = NumericStats::GetMax<T>(rstats);
    if constexpr (FALLS) {
      std::swap(rmin, rmax);
    }
    T min, max;
    if (!OP::Operation(NumericStats::GetMin<T>(lstats), rmin, min) ||
        !OP::Operation(NumericStats::GetMax<T>(lstats), rmax, max)) {
      return true;
    }
    new_min = NumericStatsValue(type, min);
    new_max = NumericStatsValue(type, max);
    return false;
  }
};

struct DecimalArithmeticBindData : public FunctionData {
  DecimalArithmeticBindData() {}

  std::unique_ptr<FunctionData> Copy() const override {
    auto res = std::make_unique<DecimalArithmeticBindData>();
    res->check_overflow = check_overflow;
    return std::move(res);
  }

  bool Equals(const FunctionData& other_p) const override {
    const auto& other = downCast<DecimalArithmeticBindData>(other_p);
    return other.check_overflow == check_overflow;
  }

  bool check_overflow{false};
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
    const auto type = expr.GetReturnType().InternalType();
    if (!IntegralTypes::Contains(type)) {
      return nullptr;
    }
    potential_overflow = irs::Resolve<IntegralTypes>(type, [&]<typename T> {
      return PROPAGATE::template Operation<T, OP>(expr.GetReturnType(), lstats,
                                                  rstats, new_min, new_max);
    });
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
      GetScalarBinaryFunction<BASEOP>(expr.GetReturnType().InternalType()));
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
  for (const auto& argument : arguments) {
    if (argument->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
      continue;
    }
    uint8_t width, scale;
    auto can_convert =
      argument->GetReturnType().GetDecimalProperties(width, scale);
    if (!can_convert) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Could not convert type ", argument->GetReturnType().ToString(),
                " to a decimal."));
    }
    max_width = std::max(max_width, width);
    max_scale = std::max<uint8_t>(scale, max_scale);
    max_width_over_scale =
      std::max<uint8_t>(width - scale, max_width_over_scale);
  }
  D_ASSERT(max_width > 0);
  uint8_t required_width =
    std::max<uint8_t>(max_scale + max_width_over_scale, max_width);
  if constexpr (!IS_MODULO) {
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
  if constexpr (IS_SUBTRACT) {
    bound_function.SetStatisticsCallback(
      PropagateNumericStats<TryDecimalSubtract,
                            MonotonePropagateStatistics</*FALLS=*/true>,
                            SubtractOperator>);
  } else {
    bound_function.SetStatisticsCallback(
      PropagateNumericStats<TryDecimalAdd,
                            MonotonePropagateStatistics</*FALLS=*/false>,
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
  bound_function.GetArguments() = std::move(arguments);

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

template<typename OP, typename CHECKED_OP, typename TRY_OP, typename PROPAGATE>
ScalarFunction NumericBinary(const LogicalType& type) {
  if (type.IsIntegral()) {
    return ScalarFunction(
      {type, type}, type,
      GetOverflowCheckFunction<CHECKED_OP, IntegerOverflowMode::ERROR>(
        type.InternalType()),
      BindIntegerArithmetic<CHECKED_OP>,
      PropagateNumericStats<TRY_OP, PROPAGATE, OP>);
  }
  ScalarFunction function({type, type}, type,
                          GetScalarBinaryFunction<OP>(type.InternalType()));
  if (type.IsFloating()) {
    function.SetStatisticsCallback(PropagateFloatingStats<PROPAGATE, OP>);
  }
  return function;
}

template<typename OP, typename OVERFLOW_CHECK>
ScalarFunction DecimalBinary(const LogicalType& type,
                             bind_scalar_function_t bind) {
  ScalarFunction function({type, type}, type, nullptr, bind);
  function.SetSerializeCallback(SerializeDecimalArithmetic);
  function.SetDeserializeCallback(
    DeserializeDecimalArithmetic<OP, OVERFLOW_CHECK>);
  return function;
}

template<typename TA, typename TB, typename OP>
void ShiftByInterval(DataChunk& input, ExpressionState& state, Vector& result) {
  constexpr bool INTERVAL_FIRST = std::is_same_v<TA, interval_t>;
  using T = std::conditional_t<INTERVAL_FIRST, TB, TA>;
  const auto& interval = input.data[!INTERVAL_FIRST];
  if (interval.GetVectorType() != VectorType::CONSTANT_VECTOR ||
      ConstantVector::IsNull(interval)) {
    ScalarFunction::BinaryFunction<TA, TB, timestamp_t, OP>(input, state,
                                                            result);
    return;
  }
  const auto shift = *ConstantVector::GetData<interval_t>(interval);
  const auto shift_row = [shift](T value) {
    return OP::template Operation<T, interval_t, timestamp_t>(value, shift);
  };
  constexpr int32_t sign = std::is_same_v<OP, SubtractOperator> ? -1 : 1;
  UnaryExecutor::Execute<T, timestamp_t>(
    input.data[INTERVAL_FIRST], result,
    absl::Overload{shift_row, AddIntervalBatch(shift, sign)});
}

template<typename TA, typename TB, typename TR, typename OP>
scalar_function_t TemporalCallback() {
  constexpr bool HAS_INTERVAL =
    std::is_same_v<TA, interval_t> || std::is_same_v<TB, interval_t>;
  if constexpr (HAS_INTERVAL && std::is_same_v<TR, timestamp_t>) {
    return ShiftByInterval<TA, TB, OP>;
  } else {
    return ScalarFunction::BinaryFunction<TA, TB, TR, OP>;
  }
}

template<typename TA, typename TB, typename TR, typename OP>
ScalarFunction TemporalBinary(
  const std::vector<ArgProperties>& properties = {}) {
  ScalarFunction function(
    {PrimitiveToLogicalType<TA>(), PrimitiveToLogicalType<TB>()},
    PrimitiveToLogicalType<TR>(), TemporalCallback<TA, TB, TR, OP>());
  function.SetFallible();
  if (!properties.empty()) {
    function.SetArgProperties(properties);
  }
  return function;
}

template<idx_t INTERVAL>
ScalarFunction ShiftsTimestamp(ScalarFunction function) {
  function.SetBindCallback(BindTimestampShift<INTERVAL>);
  return function;
}

}  // namespace

bool ArithmeticWraps(const BoundFunctionExpression& arithmetic) {
  return arithmetic.GetReturnType().IsIntegral() &&
         arithmetic.Function().GetErrorMode() == FunctionErrors::CANNOT_ERROR;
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
  const auto inc = ArgProperties().StrictlyIncreasing();
  const auto unset = ArgProperties();
  ScalarFunctionSet add("+");
  for (auto& type : LogicalType::Numeric()) {
    const bool is_decimal = type.id() == LogicalTypeId::DECIMAL;
    // unary add function is a nop, but only exists for numeric types
    ScalarFunction nop({type}, type, ScalarFunction::NopFunction,
                       is_decimal ? NopDecimalBind : nullptr);
    nop.SetUnaryArgProperties(inc);
    add.AddFunction(nop);
    // binary add function adds two numbers together
    auto function =
      is_decimal
        ? DecimalBinary<AddOperator, DecimalAddOverflowCheck>(
            type, BindDecimalAddSubtract<AddOperator, DecimalAddOverflowCheck>)
        : NumericBinary<AddOperator, AddOperatorOverflowCheck, TryAddOperator,
                        MonotonePropagateStatistics</*FALLS=*/false>>(type);
    function.SetFallible();
    function.SetArgProperties({inc, inc});
    add.AddFunction(function);
  }
  // we can add integers to dates
  add.AddFunction(
    TemporalBinary<date_t, int32_t, date_t, AddOperator>({inc, inc}));
  add.AddFunction(
    TemporalBinary<int32_t, date_t, date_t, AddOperator>({inc, inc}));
  // we can add intervals together
  add.AddFunction(
    TemporalBinary<interval_t, interval_t, interval_t, AddOperator>(
      {inc, inc}));
  // we can add intervals to dates/times/timestamps
  // INTERVAL ordering uses 30-day months but DATE arithmetic uses
  // calendar months, e.g. '2025-02-01' + INTERVAL '29 days' =
  // '2025-03-02' > + INTERVAL '1 month' = '2025-03-01'.
  add.AddFunction(TemporalBinary<date_t, interval_t, timestamp_t, AddOperator>(
    {ArgProperties().NonDecreasing(), unset}));
  add.AddFunction(TemporalBinary<interval_t, date_t, timestamp_t, AddOperator>(
    {unset, ArgProperties().NonDecreasing()}));

  // TIME +/- INTERVAL wraps modulo 24h.
  add.AddFunction(
    TemporalBinary<dtime_t, interval_t, dtime_t, AddTimeOperator>());
  add.AddFunction(
    TemporalBinary<interval_t, dtime_t, dtime_t, AddTimeOperator>());

  add.AddFunction(ShiftsTimestamp<1>(
    TemporalBinary<timestamp_t, interval_t, timestamp_t, AddOperator>(
      {inc, unset})));
  add.AddFunction(ShiftsTimestamp<0>(
    TemporalBinary<interval_t, timestamp_t, timestamp_t, AddOperator>(
      {unset, inc})));

  add.AddFunction(
    TemporalBinary<dtime_tz_t, interval_t, dtime_tz_t, AddTimeOperator>());
  add.AddFunction(
    TemporalBinary<interval_t, dtime_tz_t, dtime_tz_t, AddTimeOperator>());

  // we can add times to dates
  add.AddFunction(TemporalBinary<dtime_t, date_t, timestamp_t, AddOperator>());
  add.AddFunction(TemporalBinary<date_t, dtime_t, timestamp_t, AddOperator>());

  // we can add times with time zones (offsets) to dates
  // DATE + TIME_TZ -> TIMESTAMP_TZ orders in UTC, but TIME_TZ ordering
  // does not agree with UTC instant ordering -- corner-evaluation picks
  // the wrong extremum.
  for (auto function :
       {TemporalBinary<dtime_tz_t, date_t, timestamp_t, AddOperator>(),
        TemporalBinary<date_t, dtime_tz_t, timestamp_t, AddOperator>()}) {
    function.SetReturnType(LogicalType::TIMESTAMP_TZ);
    add.AddFunction(function);
  }

  // we can add lists together
  add.AddFunction(ListConcatFun::GetFunction());

  // we can add bignums together
  ScalarFunction bignum({LogicalType::BIGNUM, LogicalType::BIGNUM},
                        LogicalType::BIGNUM, BignumAdd);
  bignum.SetFallible();
  bignum.SetArgProperties({inc, inc});
  add.AddFunction(bignum);

  add.ApplyToFunctions(NameOperatorParameters);
  return add;
}

//===--------------------------------------------------------------------===//
// - [subtract]
//===--------------------------------------------------------------------===//
template<>
interval_t NegateOperator::Operation(interval_t input) {
  if (!CanNegate(input.months) || !CanNegate(input.days) ||
      !CanNegate(input.micros)) {
    Interval::ThrowOutOfRange();
  }
  return {
    .months = -input.months,
    .days = -input.days,
    .micros = -input.micros,
  };
}

static std::unique_ptr<FunctionData> DecimalNegateBind(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();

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

static ScalarFunction NegateFunction(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::DECIMAL:
      return ScalarFunction({type}, type, nullptr, DecimalNegateBind);
    case LogicalTypeId::BIGNUM:
      return ScalarFunction({type}, type, BignumNegate);
    default:
      break;
  }
  auto function =
    type.id() == LogicalTypeId::INTERVAL
      ? ScalarFunction(
          {type}, type,
          ScalarFunction::UnaryFunction<interval_t, interval_t, NegateOperator>)
      : ScalarFunction(
          {type}, type,
          type.IsIntegral()
            ? GetOverflowCheckFunction<NegateOperator,
                                       IntegerOverflowMode::ERROR>(
                type.InternalType())
            : ScalarFunction::GetScalarUnaryFunction<NegateOperator>(type),
          IntegerNegateBind);
  function.SetFallible();
  return function;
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

ScalarFunctionSet OperatorSubtractFun::GetFunctions() {
  const auto inc = ArgProperties().StrictlyIncreasing();
  const auto dec = ArgProperties().StrictlyDecreasing();
  const auto unset = ArgProperties();
  ScalarFunctionSet subtract("-");
  const auto add_negate = [&](const LogicalType& type) {
    auto function = NegateFunction(type);
    function.SetUnaryArgProperties(dec);
    subtract.AddFunction(function);
  };
  for (auto& type : LogicalType::Numeric()) {
    // unary subtract function, negates the input (i.e. multiplies by -1)
    add_negate(type);
    // binary subtract function "a - b", subtracts b from a
    auto function =
      type.id() == LogicalTypeId::DECIMAL
        ? DecimalBinary<SubtractOperator, DecimalSubtractOverflowCheck>(
            type, BindDecimalAddSubtract<SubtractOperator,
                                         DecimalSubtractOverflowCheck, true>)
        : NumericBinary<SubtractOperator, SubtractOperatorOverflowCheck,
                        TrySubtractOperator,
                        MonotonePropagateStatistics</*FALLS=*/true>>(type);
    function.SetFallible();
    function.SetArgProperties({inc, dec});
    subtract.AddFunction(function);
  }
  add_negate(LogicalType::BIGNUM);
  ScalarFunction bignum({LogicalType::BIGNUM, LogicalType::BIGNUM},
                        LogicalType::BIGNUM, BignumSubtract);
  bignum.SetFallible();
  bignum.SetArgProperties({inc, dec});
  subtract.AddFunction(bignum);
  // we can subtract dates from each other
  ScalarFunction dates({LogicalType::DATE, LogicalType::DATE},
                       LogicalType::BIGINT, SubtractDates, nullptr,
                       PropagateDaysBetweenStats);
  dates.SetFallible();
  dates.SetArgProperties({inc, dec});
  subtract.AddFunction(dates);
  // we can subtract integers from dates
  subtract.AddFunction(
    TemporalBinary<date_t, int32_t, date_t, SubtractOperator>({inc, dec}));
  // we can subtract timestamps from each other
  auto timestamps =
    TemporalBinary<timestamp_t, timestamp_t, interval_t, SubtractOperator>(
      {inc, dec});
  subtract.AddFunction(timestamps);
  timestamps.GetSignature().GetParameter(0).SetType(LogicalType::TIMESTAMP_TZ);
  timestamps.GetSignature().GetParameter(1).SetType(LogicalType::TIMESTAMP_TZ);
  subtract.AddFunction(timestamps);
  // we can subtract intervals from each other
  subtract.AddFunction(
    TemporalBinary<interval_t, interval_t, interval_t, SubtractOperator>(
      {inc, dec}));
  // we can subtract intervals from dates/times/timestamps, but not the other
  // way around
  // Monotonic in DATE only; INTERVAL ordering uses 30-day months but DATE
  // arithmetic uses calendar months so monotonicity in the INTERVAL arg
  // is broken (see OperatorAddFun).
  subtract.AddFunction(
    TemporalBinary<date_t, interval_t, timestamp_t, SubtractOperator>(
      {ArgProperties().NonDecreasing(), unset}));
  // TIME - INTERVAL wraps modulo 24h (e.g. 04:00 - INTERVAL '5 hours' =
  // 23:00), so monotonicity in either argument does not hold.
  subtract.AddFunction(
    TemporalBinary<dtime_t, interval_t, dtime_t, SubtractTimeOperator>());
  auto times =
    TemporalBinary<dtime_t, dtime_t, interval_t, SubtractOperator>({inc, dec});
  times.SetErrorMode(FunctionErrors::CANNOT_ERROR);
  subtract.AddFunction(times);
  subtract.AddFunction(ShiftsTimestamp<1>(
    TemporalBinary<timestamp_t, interval_t, timestamp_t, SubtractOperator>(
      {inc, unset})));
  subtract.AddFunction(
    TemporalBinary<dtime_tz_t, interval_t, dtime_tz_t, SubtractTimeOperator>());
  // we can negate intervals
  add_negate(LogicalType::INTERVAL);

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
  for (const auto& argument : arguments) {
    if (argument->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
      continue;
    }
    uint8_t width, scale;
    auto can_convert =
      argument->GetReturnType().GetDecimalProperties(width, scale);
    if (!can_convert) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Could not convert type ", argument->GetReturnType().ToString(),
                " to a decimal?"));
    }
    max_width = std::max<uint8_t>(width, max_width);
    result_width += width;
    result_scale += scale;
  }
  D_ASSERT(max_width > 0);
  if (result_scale > Decimal::MAX_WIDTH_DECIMAL) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
      ERR_MSG(
        "Needed scale ", result_scale,
        " to accurately represent the multiplication result, but this is out "
        "of range of the DECIMAL type. Max scale is ",
        Decimal::MAX_WIDTH_DECIMAL,
        "; could not perform an accurate multiplication. Either add a cast to "
        "DOUBLE, or add an explicit cast to a decimal with a lower scale."));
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
    multiply.AddFunction(
      type.id() == LogicalTypeId::DECIMAL
        ? DecimalBinary<MultiplyOperator, DecimalMultiplyOverflowCheck>(
            type, BindDecimalMultiply)
        : NumericBinary<MultiplyOperator, MultiplyOperatorOverflowCheck,
                        TryMultiplyOperator, MultiplyPropagateStatistics>(
            type));
  }
  multiply.AddFunction(
    TemporalBinary<interval_t, double, interval_t, MultiplyOperator>());
  multiply.AddFunction(
    TemporalBinary<double, interval_t, interval_t, MultiplyOperator>());
  multiply.AddFunction(
    TemporalBinary<int64_t, interval_t, interval_t, MultiplyOperator>());
  multiply.AddFunction(
    TemporalBinary<interval_t, int64_t, interval_t, MultiplyOperator>());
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
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Hugeint division by zero!"));
  }
  return left / right;
}

template<>
interval_t DivideOperator::Operation(interval_t left, double right) {
  interval_t result;
  if (!TryDivideInterval(left, right, result)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Overflow in INTERVAL division"));
  }

  return result;
}

namespace {

[[noreturn, gnu::noinline]] void ThrowDivisionByZero(ExpressionState& state) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_DIVISION_BY_ZERO),
    ERR_MSG("Division by zero in expression ", state.expr.ToString(),
            ". Use TRY(...) to return NULL for this expression."));
}

[[noreturn, gnu::noinline]] void ThrowDivisionOverflow(int64_t left,
                                                       int64_t right) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                  ERR_MSG("Overflow in division of ", left, " / ", right));
}

[[noreturn, gnu::noinline]] void ThrowDivisionOverflow(hugeint_t left,
                                                       hugeint_t right) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                  ERR_MSG("Overflow in division of ", left.ToString(), " / ",
                          right.ToString()));
}

struct DivisionWrapper {
  template<typename FUNC, typename OP, typename LEFT_TYPE, typename RIGHT_TYPE,
           typename RESULT_TYPE>
  static inline RESULT_TYPE Operation(FUNC fun, LEFT_TYPE left,
                                      RIGHT_TYPE right, ValidityMask& mask,
                                      idx_t idx) {
    if constexpr (std::is_same_v<LEFT_TYPE, hugeint_t> ||
                  (std::is_integral_v<LEFT_TYPE> &&
                   std::is_signed_v<LEFT_TYPE>)) {
      if (left == NumericLimits<LEFT_TYPE>::Minimum() && right == -1) {
        if constexpr (std::is_same_v<OP, ModuloOperator>) {
          return RESULT_TYPE(0);
        } else {
          ThrowDivisionOverflow(left, right);
        }
      }
    }
    if (right == 0) {
      if constexpr (std::is_floating_point_v<LEFT_TYPE>) {
        if (Value::IsNan(left)) {
          return OP::template Operation<LEFT_TYPE, RIGHT_TYPE, RESULT_TYPE>(
            left, right);
        }
      }
      ThrowDivisionByZero(fun.get());
    }
    return OP::template Operation<LEFT_TYPE, RIGHT_TYPE, RESULT_TYPE>(left,
                                                                      right);
  }

  static constexpr bool ADDS_NULLS = false;
};

template<typename TA, typename TB, typename TC, typename OP>
void BinaryScalarFunctionZeroCheck(DataChunk& input, ExpressionState& state,
                                   Vector& result) {
  BinaryExecutor::ExecuteWithWrapper<TA, TB, TC, OP, DivisionWrapper>(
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
    BinaryScalarFunctionZeroCheck<T, T, T, OP>(input, state, result);
  }
}

template<typename OP>
scalar_function_t GetBinaryFunctionZeroCheck(PhysicalType type) {
  return irs::Resolve<NumericTypes>(type, [&]<typename T> -> scalar_function_t {
    if constexpr (std::is_floating_point_v<T>) {
      return BinaryFloatingPointZeroCheck<T, OP>;
    } else {
      return BinaryScalarFunctionZeroCheck<T, T, T, OP>;
    }
  });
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
                                  DivideOperator>);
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
    return MultiplyPropagateStatistics::Operation<T, OP>(type, lstats, rstats,
                                                         new_min, new_max);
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
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Hugeint division by zero!"));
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
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
        ERR_MSG("Cannot interpolate between -infinity and infinity"));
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
