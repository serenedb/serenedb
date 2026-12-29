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

#include <cmath>

#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/aggregate/algebraic/functions.hpp"
#include "server/function/aggregate/distributive_function_utils.hpp"
#include "server/function/aggregate/sum_helpers.hpp"
#include "server/function/set.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {
namespace {

template<typename T>
struct AvgState {
  static constexpr const char* STATE_NAMES[] = {"count", "value"};
  using STATE_TYPE = StructStateType<uint64_t, T>;

  uint64_t count;
  T value;

  void Combine(const AvgState<T>& other) {
    this->count += other.count;
    CombineSumStateValue(this->value, other.value);
  }
};

struct IntervalAvgState {
  static constexpr const char* STATE_NAMES[] = {"count", "value"};
  using STATE_TYPE = StructStateType<int64_t, interval_t>;

  int64_t count;
  interval_t value;

  void Combine(const IntervalAvgState& other) {
    this->count += other.count;
    CombineSumStateValue(this->value, other.value);
  }
};

struct KahanAvgState {
  static constexpr const char* STATE_NAMES[] = {"count", "value", "err"};
  using STATE_TYPE = StructStateType<uint64_t, double, double>;

  uint64_t count;
  double value;
  double err;

  void Combine(const KahanAvgState& other) {
    this->count += other.count;
    KahanAddInternal(other.value, this->value, this->err);
    this->err += other.err;
  }
};

long double ToLongDouble(const hugeint_t value) {
  return static_cast<long double>(value.upper) * 0x1p64L +
         static_cast<long double>(value.lower);
}

struct AverageDecimalBindData : public FunctionData {
  explicit AverageDecimalBindData(long double scale) : scale(scale) {}

  long double scale;

 public:
  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<AverageDecimalBindData>(scale);
  }

  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<AverageDecimalBindData>(other_p);
    return scale == other.scale;
  }
};

struct AverageSetOperation {
  template<typename STATE>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&) {
    target.Combine(source);
  }
  template<typename STATE>
  static void AddValues(STATE& state, idx_t count) {
    state.count += count;
  }
};

template<typename T>
T GetAverageDivident(uint64_t count, optional_ptr<FunctionData> bind_data) {
  T divident = T(count);
  if (bind_data) {
    auto& avg_bind_data = downCast<AverageDecimalBindData>(*bind_data);
    divident *= avg_bind_data.scale;
  }
  return divident;
}

template<typename ADD>
struct AverageOperation : BaseSumOperation<AverageSetOperation, ADD> {
  template<typename STATE, typename OP>
  static void RepeatedCombine(const STATE& source, STATE& target,
                              AggregateInputData&, idx_t count) {
    if (source.count == 0) {
      return;
    }
    if (target.count == 0) {
      target = STATE{};
    }
    RepeatedStateValue::Add(target.count,
                            RepeatedStateValue::Multiply(source.count, count));
    RepeatedStateValue::AddRepeated(target, source.value, count);
  }
};

struct IntegerAverageOperation : AverageOperation<RegularAdd> {
  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.count == 0) {
      finalize_data.ReturnNull();
    } else {
      double divident =
        GetAverageDivident<double>(state.count, finalize_data.input.bind_data);
      target = double(state.value) / divident;
    }
  }
};

template<typename ADD>
struct HugeintAverageOperation : AverageOperation<ADD> {
  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.count == 0) {
      finalize_data.ReturnNull();
      return;
    }
    target = static_cast<T>(ToLongDouble(state.value) /
                            GetAverageDivident<long double>(
                              state.count, finalize_data.input.bind_data));
  }
};

struct SmallIntegerAverageOperation : HugeintAverageOperation<AddToHugeint>,
                                      SmallHugeintInputs<AverageSetOperation> {
};

struct DiscreteAverageOperation : AverageOperation<AddToHugeint>,
                                  SmallHugeintInputs<AverageSetOperation> {
  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.count == 0) {
      finalize_data.ReturnNull();
    } else {
      hugeint_t remainder;
      if (!Hugeint::TryCast(
            Hugeint::DivMod(state.value, state.count, remainder), target)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                        ERR_MSG("Average out of range"));
      }
      // Round the result
      target += (remainder > (state.count / 2));
    }
  }
};

template<typename INPUT, typename RESULT = INPUT, int64_t UNITS = 1>
struct TimestampAverageOperation : AverageOperation<AddToHugeint> {
  static constexpr uint64_t INFINITE_COUNT =
    std::numeric_limits<uint64_t>::max();
  static constexpr uint64_t SAW_INFINITY = 1;
  static constexpr uint64_t SAW_NEGATIVE_INFINITY = 2;

  template<typename STATE>
  [[gnu::noinline]] static void AddInfinities(STATE& state,
                                              uint64_t infinities) {
    if (state.count != INFINITE_COUNT) {
      state.count = INFINITE_COUNT;
      state.value = hugeint_t(0);
    }
    state.value.lower |= infinities;
  }

  template<typename STATE>
  static bool TryAddInfinity(STATE& state, auto input) {
    if (INPUT(input).IsFinite()) [[likely]] {
      return false;
    }
    AddInfinities(state, input > 0 ? SAW_INFINITY : SAW_NEGATIVE_INFINITY);
    return true;
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput& unary_input) {
    if (!TryAddInfinity(state, input) && state.count != INFINITE_COUNT) {
      DiscreteAverageOperation::Operation<INPUT_TYPE, STATE, OP>(state, input,
                                                                 unary_input);
    }
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput& unary_input, idx_t count) {
    if (!TryAddInfinity(state, input) && state.count != INFINITE_COUNT) {
      DiscreteAverageOperation::ConstantOperation<INPUT_TYPE, STATE, OP>(
        state, input, unary_input, count);
    }
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&) {
    if (source.count == INFINITE_COUNT) {
      AddInfinities(target, source.value.lower);
    } else if (target.count != INFINITE_COUNT) {
      target.Combine(source);
    }
  }

  template<typename STATE, typename OP>
  static void RepeatedCombine(const STATE& source, STATE& target,
                              AggregateInputData& input, idx_t count) {
    if (source.count == INFINITE_COUNT || target.count == INFINITE_COUNT) {
      Combine<STATE, OP>(source, target, input);
    } else {
      AverageOperation<AddToHugeint>::RepeatedCombine<STATE, OP>(source, target,
                                                                 input, count);
      if (target.count == INFINITE_COUNT) {
        ThrowCombineOverflow();
      }
    }
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.count != INFINITE_COUNT) {
      auto scaled = state;
      if constexpr (UNITS != 1) {
        scaled.value *= hugeint_t(UNITS);
      }
      DiscreteAverageOperation::Finalize<T, STATE>(scaled, target,
                                                   finalize_data);
    } else if (state.value == hugeint_t(SAW_INFINITY)) {
      target = RESULT::infinity().value;
    } else if (state.value == hugeint_t(SAW_NEGATIVE_INFINITY)) {
      target = RESULT::ninfinity().value;
    } else {
      finalize_data.ReturnNull();
    }
  }
};

struct TimeAverageOperation : public DiscreteAverageOperation {
  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.count == 0) {
      finalize_data.ReturnNull();
    } else {
      target = {.months = 0,
                .days = 0,
                .micros = std::llrint(Hugeint::Cast<double>(state.value) /
                                      state.count)};
    }
  }
};

struct NumericAverageOperation : AverageOperation<RegularAdd> {
  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.count == 0) {
      finalize_data.ReturnNull();
    } else {
      target = state.value / state.count;
    }
  }
};

struct KahanAverageOperation : BaseSumOperation<AverageSetOperation, KahanAdd>,
                               ClusteredStateCopy {
  template<typename INPUT_TYPE, typename STATE>
  static void UpdateClusteredLocal(STATE& local, const INPUT_TYPE& input,
                                   idx_t count = 1) {
    local.count += count;
    KahanAdd::AddConstant(local, input, count);
  }

  template<typename INPUT_TYPE, typename STATE>
  static void UpdateClusteredLocalRun(STATE& local, const INPUT_TYPE* input,
                                      idx_t count) {
    local.count += count;
    KahanAddRun(input, count, local.value, local.err);
  }

  template<typename STATE, typename OP>
  static void RepeatedCombine(const STATE& source, STATE& target,
                              AggregateInputData&, idx_t count) {
    RepeatedStateValue::Add(target.count,
                            RepeatedStateValue::Multiply(source.count, count));
    KahanAddRepeated(source.value, source.err, count, target.value, target.err);
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.count == 0) {
      finalize_data.ReturnNull();
    } else {
      target = KahanFinalize(state.value, state.err) /
               static_cast<double>(state.count);
    }
  }
};

struct IntervalAverageOperation : AverageOperation<CheckedAdd> {
  template<typename RESULT_TYPE, typename STATE>
  static void Finalize(STATE& state, RESULT_TYPE& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.count == 0) {
      finalize_data.ReturnNull();
    } else if (!TryDivideInterval(state.value, static_cast<double>(state.count),
                                  target)) {
      MultiplyOperator::ThrowIntervalOutOfRange();
    }
  }
};

struct TimeTZAverageOperation : AverageOperation<AddToHugeint> {
  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput& aggr_unary) {
    const auto micros = Time::NormalizeTimeTZ(input).value;
    AverageSetOperation::template AddValues<STATE>(state, 1);
    AddSmallToHugeint::template AddNumber<STATE, int64_t>(state, micros);
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput& aggr_unary, idx_t count) {
    const auto micros = Time::NormalizeTimeTZ(input).value;
    AverageSetOperation::template AddValues<STATE>(state, count);
    AddToHugeint::template AddConstant<STATE, int64_t>(state, micros, count);
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.count == 0) {
      finalize_data.ReturnNull();
    } else {
      uint64_t remainder;
      auto micros = Hugeint::Cast<int64_t>(
        Hugeint::DivModPositive(state.value, state.count, remainder));
      // Round the result
      micros += (remainder > (state.count / 2));
      target = dtime_tz_t(dtime_t(micros), 0);
    }
  }
};

template<typename STATE, typename INPUT, typename RESULT, typename OP>
AggregateFunction MakeAverage(const LogicalType& type,
                              const LogicalType& result) {
  AggregateFunction function =
    AggregateFunction::UnaryAggregate<STATE, INPUT, RESULT, OP>(type, result);
  function.GetSignature().GetParameter(0) = {"x", type};
  return function;
}

AggregateFunction GetAverageAggregate(PhysicalType type) {
  switch (type) {
    case PhysicalType::INT8:
      return MakeAverage<AvgState<int64_t>, int8_t, double,
                         IntegerAverageOperation>(LogicalType::TINYINT,
                                                  LogicalType::DOUBLE);
    case PhysicalType::INT16:
      return MakeAverage<AvgState<int64_t>, int16_t, double,
                         IntegerAverageOperation>(LogicalType::SMALLINT,
                                                  LogicalType::DOUBLE);
    case PhysicalType::INT32:
      return MakeAverage<AvgState<hugeint_t>, int32_t, double,
                         SmallIntegerAverageOperation>(LogicalType::INTEGER,
                                                       LogicalType::DOUBLE);
    case PhysicalType::INT64:
      return MakeAverage<AvgState<hugeint_t>, int64_t, double,
                         SmallIntegerAverageOperation>(LogicalType::BIGINT,
                                                       LogicalType::DOUBLE);
    case PhysicalType::INT128:
      return MakeAverage<AvgState<hugeint_t>, hugeint_t, double,
                         HugeintAverageOperation<CheckedAdd>>(
        LogicalType::HUGEINT, LogicalType::DOUBLE);
    default:
      SDB_UNREACHABLE();
  }
}

std::unique_ptr<FunctionData> BindDecimalAvg(
  BindAggregateFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  auto decimal_type = input.GetArguments()[0]->GetReturnType();
  const auto scale = DecimalType::GetScale(decimal_type);
  function.ReplaceImplementation(
    GetAverageAggregate(decimal_type.InternalType()));
  function.SetName("avg");
  function.GetArguments()[0] = std::move(decimal_type);
  return std::make_unique<AverageDecimalBindData>(
    ToLongDouble(Hugeint::POWERS_OF_TEN[scale]));
}

template<typename TIMESTAMP>
AggregateFunction MakeTimestampAverage(const LogicalType& type) {
  return MakeAverage<AvgState<hugeint_t>, int64_t, int64_t,
                     TimestampAverageOperation<TIMESTAMP>>(type, type);
}

}  // namespace

AggregateFunctionSet AvgFun::GetFunctions() {
  AggregateFunctionSet avg;

  AggregateFunction decimal_avg(
    {}, LogicalType::DOUBLE, nullptr, nullptr, nullptr, nullptr, nullptr,
    FunctionNullHandling::DEFAULT_NULL_HANDLING, nullptr, BindDecimalAvg);
  decimal_avg.GetSignature().AddParameter("x", LogicalTypeId::DECIMAL);
  avg.AddFunction(decimal_avg);
  avg.AddFunction(GetAverageAggregate(PhysicalType::INT8));
  avg.AddFunction(GetAverageAggregate(PhysicalType::INT16));
  avg.AddFunction(GetAverageAggregate(PhysicalType::INT32));
  avg.AddFunction(GetAverageAggregate(PhysicalType::INT64));
  avg.AddFunction(GetAverageAggregate(PhysicalType::INT128));
  avg.AddFunction(MakeAverage<IntervalAvgState, interval_t, interval_t,
                              IntervalAverageOperation>(LogicalType::INTERVAL,
                                                        LogicalType::INTERVAL));
  avg.AddFunction(
    MakeAverage<AvgState<double>, double, double, NumericAverageOperation>(
      LogicalType::DOUBLE, LogicalType::DOUBLE));
  avg.AddFunction(
    MakeAverage<AvgState<double>, float, double, NumericAverageOperation>(
      LogicalType::FLOAT, LogicalType::DOUBLE));

  auto date_avg = MakeAverage<
    AvgState<hugeint_t>, int32_t, int64_t,
    TimestampAverageOperation<date_t, timestamp_t, Interval::MICROS_PER_DAY>>(
    LogicalType::DATE, LogicalType::TIMESTAMP);
  date_avg.SetFallible();
  avg.AddFunction(std::move(date_avg));
  avg.AddFunction(MakeTimestampAverage<timestamp_t>(LogicalType::TIMESTAMP));
  avg.AddFunction(
    MakeTimestampAverage<timestamp_tz_t>(LogicalType::TIMESTAMP_TZ));
  avg.AddFunction(
    MakeTimestampAverage<timestamp_sec_t>(LogicalType::TIMESTAMP_S));
  avg.AddFunction(
    MakeTimestampAverage<timestamp_ms_t>(LogicalType::TIMESTAMP_MS));
  avg.AddFunction(
    MakeTimestampAverage<timestamp_ns_t>(LogicalType::TIMESTAMP_NS));
  avg.AddFunction(
    MakeTimestampAverage<timestamp_tz_ns_t>(LogicalType::TIMESTAMP_TZ_NS));

  avg.AddFunction(
    MakeAverage<AvgState<hugeint_t>, int64_t, interval_t, TimeAverageOperation>(
      LogicalType::TIME, LogicalType::INTERVAL));
  avg.AddFunction(MakeAverage<AvgState<hugeint_t>, dtime_tz_t, dtime_tz_t,
                              TimeTZAverageOperation>(LogicalType::TIME_TZ,
                                                      LogicalType::TIME_TZ));
  avg.AddFunction(MakeAverage<AvgState<hugeint_t>, int64_t, int64_t,
                              DiscreteAverageOperation>(LogicalType::TIME_NS,
                                                        LogicalType::TIME_NS));

  return avg;
}

AggregateFunction FAvgFun::GetFunction() {
  return MakeAverage<KahanAvgState, double, double, KahanAverageOperation>(
    LogicalType::DOUBLE, LogicalType::DOUBLE);
}

}  // namespace duckdb
