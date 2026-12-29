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

#include "iresearch/types/bignum_t.hpp"
#include "iresearch/types/decimal.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/aggregate/sum_helpers.hpp"
#include "server/function/binder.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/planner/expression/aggregate.hpp"

namespace duckdb {
namespace {

struct SumSetOperation {
  using RepeatedState = RepeatedSumState;
  static constexpr bool COUNTS_VALUES = false;

  template<typename STATE>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&) {
    if (!source.is_set) {
      return;
    }
    if (!target.is_set) {
      target.value = source.value;
      target.is_set = true;
    } else {
      CombineSumStateValue(target.value, source.value);
    }
  }
  template<typename STATE>
  static void AddValues(STATE& state, idx_t count) {
    state.is_set |= count != 0;
  }
};

struct KahanSumSetOperation {
  template<typename STATE>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&) {
    target.Combine(source);
  }
  template<typename STATE>
  static void AddValues(STATE& state, idx_t count) {
    state.is_set |= count != 0;
  }
};

template<typename ADDOP>
struct SumOperation : public ClusteredSumOperation<SumSetOperation, ADDOP> {
  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (!state.is_set) {
      finalize_data.ReturnNull();
    } else if constexpr (std::is_same_v<decltype(state.value), T>) {
      target = state.value;
    } else {
      target = Hugeint::Convert(state.value);
    }
  }
};

struct SumToHugeintOperation : public SumOperation<AddToHugeint>,
                               public SmallHugeintInputs<SumSetOperation> {};

struct CountIfOperation : public ClusteredStateCopy {
  static constexpr bool PLAIN_STATE = true;

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput&) {
    state += input;
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput&, idx_t count) {
    state += input ? static_cast<STATE>(count) : 0;
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&) {
    target += source;
  }

  template<typename STATE, typename OP>
  static void RepeatedCombine(const STATE& source, STATE& target,
                              AggregateInputData&, idx_t count) {
    RepeatedStateValue::Add(target,
                            RepeatedStateValue::Multiply(source, count));
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target, AggregateFinalizeData&) {
    target = state;
  }

  static bool IgnoreNull() { return true; }
};

struct KahanSumOperation
  : public ClusteredKahanOperation<KahanSumSetOperation> {
  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (!state.is_set) {
      finalize_data.ReturnNull();
    } else {
      target = KahanFinalize(state.value, state.err);
    }
  }
};

auto BindLogicalSum(ClientContext& context,
                    std::vector<std::unique_ptr<Expression>>& arguments) {
  std::vector<LogicalType> types;
  types.reserve(arguments.size());
  for (const auto& argument : arguments) {
    types.push_back(argument->GetReturnType());
  }
  FunctionBinder binder{context};
  return binder.ResolveFunction(
    GetBuiltinAggregateFunction(context, "sum", types), arguments);
}

void SumNoOverflowSerialize(Serializer& serializer,
                            const optional_ptr<FunctionData> bind_data,
                            const BoundAggregateFunction& function) {
  return;
}

std::unique_ptr<FunctionData> SumNoOverflowDeserialize(
  Deserializer& deserializer, BoundAggregateFunction& function) {
  auto& context = deserializer.Get<ClientContext&>();
  auto& return_type = deserializer.Get<const LogicalType&>();
  std::vector<std::unique_ptr<Expression>> arguments;
  for (const auto& argument :
       deserializer.Get<const std::vector<std::unique_ptr<Expression>>&>()) {
    arguments.push_back(argument->Copy());
  }
  auto logical = BindLogicalSum(context, arguments);
  SDB_ENSURE(
    !logical.bind_data && (return_type.IsAggregateState() ||
                           logical.function.GetReturnType() == return_type),
    "the logical signature of sum can't be read back");
  logical.function.ReplaceImplementation(function);
  function = std::move(logical.function);
  function.SetReturnType(return_type);
  return nullptr;
}

std::unique_ptr<FunctionData> SumNoOverflowBind(
  BindAggregateFunctionInput& input);

AggregateFunction GetSumAggregateNoOverflow(PhysicalType type) {
  switch (type) {
    case PhysicalType::INT32: {
      auto function =
        AggregateFunction::UnaryAggregate<SumState<int64_t>, int32_t, hugeint_t,
                                          SumOperation<RegularAdd>>(
          LogicalType::INTEGER, LogicalType::HUGEINT);
      function.GetSignature().GetParameter(0).SetName("arg");
      function.SetName("sum_no_overflow");
      function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
      function.SetBindCallback(SumNoOverflowBind);
      function.SetSerializeCallback(SumNoOverflowSerialize);
      function.SetDeserializeCallback(SumNoOverflowDeserialize);
      return function;
    }
    case PhysicalType::INT64: {
      auto function =
        AggregateFunction::UnaryAggregate<SumState<int64_t>, int64_t, hugeint_t,
                                          SumOperation<RegularAdd>>(
          LogicalType::BIGINT, LogicalType::HUGEINT);
      function.GetSignature().GetParameter(0).SetName("arg");
      function.SetName("sum_no_overflow");
      function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
      function.SetBindCallback(SumNoOverflowBind);
      function.SetSerializeCallback(SumNoOverflowSerialize);
      function.SetDeserializeCallback(SumNoOverflowDeserialize);
      return function;
    }
    default:
      throw BinderException("Unsupported internal type for sum_no_overflow");
  }
}

AggregateFunction GetSumAggregateNoOverflowDecimal() {
  AggregateFunction aggr(
    {}, LogicalTypeId::DECIMAL, nullptr, nullptr, nullptr, nullptr, nullptr,
    FunctionNullHandling::DEFAULT_NULL_HANDLING, nullptr, SumNoOverflowBind);
  aggr.GetSignature().AddParameter("arg", LogicalTypeId::DECIMAL);
  aggr.SetSerializeCallback(SumNoOverflowSerialize);
  aggr.SetDeserializeCallback(SumNoOverflowDeserialize);
  return aggr;
}

bool HasNoOverflowVariant(PhysicalType type) {
  return type == PhysicalType::INT32 || type == PhysicalType::INT64;
}

std::unique_ptr<FunctionData> SumNoOverflowBind(
  BindAggregateFunctionInput& input) {
  auto& arguments = input.GetArguments();
  const auto type = arguments[0]->GetReturnType().InternalType();
  auto logical = BindLogicalSum(input.GetClientContext(), arguments);
  if (HasNoOverflowVariant(type)) {
    logical.function.ReplaceImplementation(GetSumAggregateNoOverflow(type));
  }
  input.GetBoundFunction() = std::move(logical.function);
  return std::move(logical.bind_data);
}

std::unique_ptr<BaseStatistics> SumPropagateStats(
  ClientContext& context, BoundAggregateExpression& expr,
  AggregateStatisticsInput& input) {
  if (!input.node_stats || !input.node_stats->has_max_cardinality) {
    return nullptr;
  }
  auto& numeric_stats = input.child_stats[0];
  if (!NumericStats::HasMinMax(numeric_stats)) {
    return nullptr;
  }
  auto internal_type = numeric_stats.GetType().InternalType();
  hugeint_t max_negative = 0;
  hugeint_t max_positive = 0;
  switch (internal_type) {
    case PhysicalType::BOOL:
      max_negative = NumericStats::GetMinUnsafe<bool>(numeric_stats) ? 1 : 0;
      max_positive = NumericStats::GetMaxUnsafe<bool>(numeric_stats) ? 1 : 0;
      break;
    case PhysicalType::INT16:
      max_negative = NumericStats::GetMinUnsafe<int16_t>(numeric_stats);
      max_positive = NumericStats::GetMaxUnsafe<int16_t>(numeric_stats);
      break;
    case PhysicalType::INT32:
      max_negative = NumericStats::GetMinUnsafe<int32_t>(numeric_stats);
      max_positive = NumericStats::GetMaxUnsafe<int32_t>(numeric_stats);
      break;
    case PhysicalType::INT64:
      max_negative = NumericStats::GetMinUnsafe<int64_t>(numeric_stats);
      max_positive = NumericStats::GetMaxUnsafe<int64_t>(numeric_stats);
      break;
    case PhysicalType::INT128:
      max_negative = NumericStats::GetMinUnsafe<hugeint_t>(numeric_stats);
      max_positive = NumericStats::GetMaxUnsafe<hugeint_t>(numeric_stats);
      break;
    default:
      throw InternalException("Unsupported type for propagate sum stats");
  }

  const auto max_card = Hugeint::Convert(input.node_stats->max_cardinality);
  hugeint_t wide_negative = 0;
  hugeint_t wide_positive = 0;
  if (!Hugeint::TryMultiply(max_negative, max_card, wide_negative) ||
      !Hugeint::TryMultiply(max_positive, max_card, wide_positive)) {
    return nullptr;
  }

  // Replace with fast implementation when possible: only INT32/INT64 have a
  // narrower no-overflow implementation to swap in.
  const bool sum_fits_in_int64 =
    wide_negative > std::numeric_limits<int64_t>::min() &&
    wide_positive < std::numeric_limits<int64_t>::max();
  if (HasNoOverflowVariant(internal_type) && sum_fits_in_int64) {
    expr.FunctionMutable().ReplaceImplementation(
      GetSumAggregateNoOverflow(internal_type));
  }

  // Propagate stats.
  auto sum_min = max_negative <= 0 ? wide_negative : max_negative;
  auto sum_max = max_positive >= 0 ? wide_positive : max_positive;
  auto result = NumericStats::CreateEmpty(expr.GetReturnType()).ToUnique();
  NumericStats::SetMin(*result, Value::HUGEINT(sum_min));
  NumericStats::SetMax(*result, Value::HUGEINT(sum_max));
  result->Set(StatsInfo::CAN_HAVE_NULL_AND_VALID_VALUES);
  return result;
}

std::unique_ptr<BaseStatistics> CountIfPropagateStats(
  ClientContext& context, BoundAggregateExpression& expr,
  AggregateStatisticsInput& input) {
  auto result = SumPropagateStats(context, expr, input);
  if (result) {
    NumericStats::SetMin(*result, Value::HUGEINT(0));
  }
  return result;
}

AggregateFunction GetSumAggregate(PhysicalType type) {
  switch (type) {
    case PhysicalType::BOOL: {
      auto function =
        AggregateFunction::UnaryAggregate<SumState<int64_t>, bool, hugeint_t,
                                          SumOperation<RegularAdd>>(
          LogicalType::BOOLEAN, LogicalType::HUGEINT);
      function.GetSignature().GetParameter(0).SetName("arg");
      function.SetStatisticsCallback(SumPropagateStats);
      function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
      return function;
    }
    case PhysicalType::INT16: {
      auto function =
        AggregateFunction::UnaryAggregate<SumState<int64_t>, int16_t, hugeint_t,
                                          SumOperation<RegularAdd>>(
          LogicalType::SMALLINT, LogicalType::HUGEINT);
      function.GetSignature().GetParameter(0).SetName("arg");
      function.SetStatisticsCallback(SumPropagateStats);
      function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
      return function;
    }

    case PhysicalType::INT32: {
      auto function =
        AggregateFunction::UnaryAggregate<SumState<hugeint_t>, int32_t,
                                          hugeint_t, SumToHugeintOperation>(
          LogicalType::INTEGER, LogicalType::HUGEINT);
      function.SetPlainStateValue<SumState<hugeint_t>>();
      function.GetSignature().GetParameter(0).SetName("arg");
      function.SetStatisticsCallback(SumPropagateStats);
      function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
      return function;
    }
    case PhysicalType::INT64: {
      auto function =
        AggregateFunction::UnaryAggregate<SumState<hugeint_t>, int64_t,
                                          hugeint_t, SumToHugeintOperation>(
          LogicalType::BIGINT, LogicalType::HUGEINT);
      function.SetPlainStateValue<SumState<hugeint_t>>();
      function.GetSignature().GetParameter(0).SetName("arg");
      function.SetStatisticsCallback(SumPropagateStats);
      function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
      return function;
    }
    case PhysicalType::INT128: {
      auto function =
        AggregateFunction::UnaryAggregate<SumState<hugeint_t>, hugeint_t,
                                          hugeint_t, SumOperation<HugeintAdd>>(
          LogicalType::HUGEINT, LogicalType::HUGEINT);
      function.SetPlainStateValue<SumState<hugeint_t>>();
      function.GetSignature().GetParameter(0).SetName("arg");
      function.SetStatisticsCallback(SumPropagateStats);
      function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
      return function;
    }
    default:
      throw InternalException("Unimplemented sum aggregate");
  }
}

std::unique_ptr<FunctionData> BindDecimalSum(
  BindAggregateFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  auto decimal_type = arguments[0]->GetReturnType();
  function.ReplaceImplementation(GetSumAggregate(decimal_type.InternalType()));
  function.SetName("sum");
  function.GetArguments()[0] = decimal_type;
  function.SetReturnType(LogicalType::DECIMAL(
    Decimal::MAX_WIDTH_DECIMAL, DecimalType::GetScale(decimal_type)));
  function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
  return nullptr;
}

struct BignumState {
  bool is_set;
  BignumIntermediate value;
};

struct BignumOperation {
  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput& unary_input, idx_t count) {
    for (idx_t i = 0; i < count; i++) {
      Operation<INPUT_TYPE, STATE, OP>(state, input, unary_input);
    }
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput& unary_input) {
    if (!state.is_set) {
      state.is_set = true;
      state.value.Initialize(unary_input.input.allocator);
    }
    BignumIntermediate rhs(input);
    state.value.AddInPlace(unary_input.input.allocator, rhs);
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target,
                      AggregateInputData& input) {
    if (!source.is_set) {
      return;
    }
    if (!target.is_set) {
      target.value.Initialize(input.allocator);
      target.is_set = true;
    }
    target.value.AddInPlace(input.allocator, source.value);
  }

  template<typename TARGET_TYPE, typename STATE>
  static void Finalize(STATE& state, TARGET_TYPE& target,
                       AggregateFinalizeData& finalize_data) {
    if (!state.is_set) {
      finalize_data.ReturnNull();
    } else {
      target = state.value.ToBignum(finalize_data.input.allocator);
    }
  }

  static bool IgnoreNull() { return true; }
};

}  // namespace

AggregateFunctionSet SumFun::GetFunctions() {
  AggregateFunctionSet sum;
  // decimal
  AggregateFunction decimal_sum(
    {}, LogicalTypeId::DECIMAL, nullptr, nullptr, nullptr, nullptr, nullptr,
    FunctionNullHandling::DEFAULT_NULL_HANDLING, nullptr, BindDecimalSum);
  decimal_sum.GetSignature().AddParameter("arg", LogicalTypeId::DECIMAL);
  sum.AddFunction(decimal_sum);
  sum.AddFunction(GetSumAggregate(PhysicalType::BOOL));
  sum.AddFunction(GetSumAggregate(PhysicalType::INT16));
  sum.AddFunction(GetSumAggregate(PhysicalType::INT32));
  sum.AddFunction(GetSumAggregate(PhysicalType::INT64));
  sum.AddFunction(GetSumAggregate(PhysicalType::INT128));
  auto sum_double =
    AggregateFunction::UnaryAggregate<SumState<double>, double, double,
                                      SumOperation<RegularAdd>>(
      LogicalType::DOUBLE, LogicalType::DOUBLE);
  sum_double.SetPlainStateValue<SumState<double>>();
  sum_double.GetSignature().GetParameter(0).SetName("arg");
  sum.AddFunction(sum_double);
  auto sum_bignum =
    AggregateFunction::UnaryAggregate<BignumState, bignum_t, bignum_t,
                                      BignumOperation>(LogicalType::BIGNUM,
                                                       LogicalType::BIGNUM);
  sum_bignum.GetSignature().GetParameter(0).SetName("arg");
  sum.AddFunction(sum_bignum);
  auto sum_interval =
    AggregateFunction::UnaryAggregate<SumState<interval_t>, interval_t,
                                      interval_t, SumOperation<IntervalAdd>>(
      LogicalType::INTERVAL, LogicalType::INTERVAL);
  sum_interval.GetSignature().GetParameter(0).SetName("arg");
  sum_interval.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
  sum.AddFunction(sum_interval);
  return sum;
}

AggregateFunction CountIfFun::GetFunction() {
  auto function = AggregateFunction::UnaryAggregate<int64_t, bool, hugeint_t,
                                                    CountIfOperation>(
    LogicalType::BOOLEAN, LogicalType::HUGEINT);
  function.GetSignature().GetParameter(0).SetName("arg");
  function.SetStatisticsCallback(CountIfPropagateStats);
  function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
  function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return function;
}

AggregateFunctionSet SumNoOverflowFun::GetFunctions() {
  AggregateFunctionSet sum_no_overflow;
  sum_no_overflow.AddFunction(GetSumAggregateNoOverflow(PhysicalType::INT32));
  sum_no_overflow.AddFunction(GetSumAggregateNoOverflow(PhysicalType::INT64));
  sum_no_overflow.AddFunction(GetSumAggregateNoOverflowDecimal());
  return sum_no_overflow;
}

AggregateFunction KahanSumFun::GetFunction() {
  auto fun = AggregateFunction::UnaryAggregate<KahanSumState, double, double,
                                               KahanSumOperation>(
    LogicalType::DOUBLE, LogicalType::DOUBLE);
  fun.GetSignature().GetParameter(0).SetName("arg");
  return fun;
}

}  // namespace duckdb
