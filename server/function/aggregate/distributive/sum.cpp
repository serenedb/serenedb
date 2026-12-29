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

#include <algorithm>
#include <memory>

#include "iresearch/types/bignum.hpp"
#include "iresearch/types/decimal.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/vector/bignum.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/aggregate/distributive_function_utils.hpp"
#include "server/function/aggregate/sum_helpers.hpp"
#include "server/function/binder.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/planner/expression/aggregate.hpp"

namespace duckdb {
namespace {

struct SumSetOperation {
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
    state.is_set = true;
  }
};

struct KahanSumSetOperation {
  template<typename STATE>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&) {
    target.Combine(source);
  }
  template<typename STATE>
  static void AddValues(STATE& state, idx_t count) {
    state.is_set = true;
  }
};

template<typename SET, typename ADD>
struct ClusteredSumOperation : BaseSumOperation<SET, ADD>, ClusteredStateCopy {
  static constexpr bool ClusteredI64HugeintSum =
    std::is_same_v<ADD, AddToHugeint>;

  template<typename STATE>
  static void FlushClusteredLocal(STATE& state, STATE& local, bool saw_value) {
    if (saw_value) {
      local.is_set = true;
    }
    state = local;
  }

  template<typename INPUT_TYPE, typename STATE>
  static void UpdateClusteredLocal(STATE& local, const INPUT_TYPE& input) {
    ADD::template AddNumber<STATE, INPUT_TYPE>(local, input);
  }

  template<typename INPUT_TYPE, typename STATE>
  static void UpdateClusteredLocal(STATE& local, const INPUT_TYPE& input,
                                   idx_t count) {
    ADD::template AddConstant<STATE, INPUT_TYPE>(local, input, count);
  }

  template<typename INPUT_TYPE, typename STATE>
  static void UpdateClusteredLocalRun(STATE& local, const INPUT_TYPE* input,
                                      idx_t count) {
    if constexpr (std::is_same_v<ADD, RegularAdd> &&
                  std::is_integral_v<INPUT_TYPE> &&
                  sizeof(INPUT_TYPE) <= sizeof(int16_t)) {
      constexpr idx_t kBlock = 32768;
      for (idx_t start = 0; start < count; start += kBlock) {
        const auto end = std::min<idx_t>(count, start + kBlock);
        int32_t partial = 0;
        for (idx_t i = start; i < end; i++) {
          partial += input[i];
        }
        ADD::template AddNumber<STATE, int32_t>(local, partial);
      }
    } else if constexpr (std::is_same_v<ADD, AddToHugeint> &&
                         std::is_integral_v<INPUT_TYPE>) {
      HugeintHalves halves;
      for (idx_t i = 0; i < count; i++) {
        halves.Add(static_cast<int64_t>(input[i]));
      }
      local.value = Hugeint::Add(local.value, halves.Total());
    } else if constexpr (std::is_same_v<ADD, KahanAdd>) {
      KahanAddRun(input, count, local.value, local.err);
    } else {
      for (idx_t i = 0; i < count; i++) {
        ADD::template AddNumber<STATE, INPUT_TYPE>(local, input[i]);
      }
    }
  }

  template<typename STATE_TYPE, typename INPUT_TYPE>
  static void ExecuteFlatI64HugeintSum(const INPUT_TYPE* vals,
                                       const ClusteredAggr& clustered,
                                       const SelectionVector* isel,
                                       const sel_t* cluster_iter) {
    idx_t pos = 0;
    for (auto& run : clustered.runs()) {
      auto& state = *reinterpret_cast<STATE_TYPE*>(run.state);
      const auto* run_sel = run.sel;
      const idx_t run_count = run.count;
      if (run_count == 0) {
        continue;
      }
      state.is_set = true;
      HugeintHalves halves;
      auto add_row = [&](idx_t idx) {
        halves.Add(static_cast<int64_t>(vals[idx]));
      };
      if (cluster_iter) {
        for (idx_t k = 0; k < run_count; k++) {
          add_row(cluster_iter[pos + k]);
        }
      } else if (isel && run_sel) {
        for (idx_t k = 0; k < run_count; k++) {
          add_row(isel->get_index(run_sel[k]));
        }
      } else if (isel) {
        for (idx_t k = 0; k < run_count; k++) {
          add_row(isel->get_index(k));
        }
      } else if (run_sel) {
        for (idx_t k = 0; k < run_count; k++) {
          add_row(run_sel[k]);
        }
      } else {
        for (idx_t k = 0; k < run_count; k++) {
          add_row(k);
        }
      }
      pos += run_count;
      state.value = Hugeint::Add(state.value, halves.Total());
    }
  }

  template<typename STATE_TYPE>
  static void ExecuteDictI64HugeintSum(Vector& input,
                                       const ClusteredAggr& clustered,
                                       const int64_t* safe_vals) {
    UnifiedVectorFormat idata;
    input.ToUnifiedFormat(idata);
    const auto* dict_sel = idata.sel->data();
    auto& validity = idata.validity;
    for (auto& run : clustered.runs()) {
      auto& state = *reinterpret_cast<STATE_TYPE*>(run.state);
      const auto* run_sel = run.sel;
      const idx_t run_count = run.count;
      int64_t local64 = 0;
      if (run_sel) {
        for (idx_t k = 0; k < run_count; k++) {
          local64 += safe_vals[dict_sel[run_sel[k]]];
        }
      } else {
        for (idx_t k = 0; k < run_count; k++) {
          local64 += safe_vals[dict_sel[k]];
        }
      }
      if (local64 != 0) {
        state.is_set = true;
        state.value = Hugeint::Add(state.value, local64);
      } else if (!state.is_set) {  // rare: we added 0 -- were all values NULL?
        if (!validity.CanHaveNull()) {
          state.is_set = true;
        } else {
          for (idx_t k = 0; k < run_count; k++) {
            const idx_t i = dict_sel[run_sel ? run_sel[k] : k];
            if (validity.RowIsValidUnsafe(i)) {  // we added non-NULL
              state.is_set = true;
              break;
            }
          }
        }
      }
    }
  }
};

template<typename ADD>
struct SumOperation : ClusteredSumOperation<SumSetOperation, ADD> {
  template<typename STATE, typename OP>
  static void RepeatedCombine(const STATE& source, STATE& target,
                              AggregateInputData&, idx_t count) {
    if (source.is_set) {
      target.is_set = true;
      RepeatedStateValue::AddRepeated(target, source.value, count);
    }
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (!state.is_set) {
      finalize_data.ReturnNull();
    } else {
      target = state.value;
    }
  }
};

struct SumToHugeintOperation : SumOperation<AddToHugeint>,
                               SmallHugeintInputs<SumSetOperation> {};

struct CountIfOperation : BaseCountFunction, ClusteredStateCopy {
  static constexpr bool PLAIN_STATE = true;

  template<typename INPUT_TYPE, typename STATE>
  static void UpdateClusteredLocal(STATE& local, const INPUT_TYPE& input) {
    local += input;
  }

  template<typename INPUT_TYPE, typename STATE>
  static void UpdateClusteredLocal(STATE& local, const INPUT_TYPE& input,
                                   idx_t count) {
    local += input ? static_cast<STATE>(count) : 0;
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput&) {
    UpdateClusteredLocal(state, input);
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput&, idx_t count) {
    UpdateClusteredLocal(state, input, count);
  }

  static bool IgnoreNull() { return true; }
};

[[noreturn]] IRS_NO_INLINE void ThrowDecimalSumOverflow() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                  ERR_MSG("Overflow in SUM of DECIMAL: the result does not fit "
                          "in DECIMAL(38)"));
}

struct DecimalSumOperation : SumOperation<CheckedAdd> {
  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (!state.is_set) {
      finalize_data.ReturnNull();
      return;
    }
    if (!Decimal::FitsInt128Width(state.value)) {
      ThrowDecimalSumOverflow();
    }
    target = state.value;
  }
};

struct KahanSumOperation
  : ClusteredSumOperation<KahanSumSetOperation, KahanAdd> {
  template<typename STATE, typename OP>
  static void RepeatedCombine(const STATE& source, STATE& target,
                              AggregateInputData&, idx_t count) {
    target.is_set |= source.is_set;
    KahanAddRepeated(source.value, source.err, count, target.value, target.err);
  }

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

template<typename STATE, typename INPUT, typename RESULT, typename OP>
AggregateFunction MakeSum(const LogicalType& type, const LogicalType& result) {
  AggregateFunction function =
    AggregateFunction::UnaryAggregate<STATE, INPUT, RESULT, OP>(type, result);
  function.GetSignature().GetParameter(0) = {"arg", type};
  if constexpr (std::is_same_v<STATE, SumState<RESULT>>) {
    function.SetPlainStateValue<STATE>();
  }
  if constexpr (!std::is_floating_point_v<RESULT>) {
    function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
  }
  return function;
}

bool HasNoOverflowVariant(PhysicalType type) {
  return type == PhysicalType::INT32 || type == PhysicalType::INT64;
}

AggregateFunction GetSumAggregateNoOverflow(PhysicalType type);

void UseSumNoOverflow(BoundAggregateFunction& sum, PhysicalType input) {
  auto argument = std::move(sum.GetArguments()[0]);
  auto result = sum.GetReturnType();
  sum.ReplaceImplementation(GetSumAggregateNoOverflow(input));
  sum.GetArguments()[0] = std::move(argument);
  sum.SetReturnType(std::move(result));
}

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

std::unique_ptr<FunctionData> SumNoOverflowBind(
  BindAggregateFunctionInput& input) {
  auto& arguments = input.GetArguments();
  const auto type = arguments[0]->GetReturnType().InternalType();
  auto logical = BindLogicalSum(input.GetClientContext(), arguments);
  if (HasNoOverflowVariant(type)) {
    UseSumNoOverflow(logical.function, type);
  }
  input.GetBoundFunction() = std::move(logical.function);
  return std::move(logical.bind_data);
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
  const auto type = arguments[0]->GetReturnType().InternalType();
  auto logical = BindLogicalSum(context, arguments);
  SDB_ENSURE(HasNoOverflowVariant(type) && !logical.bind_data &&
               (return_type.IsAggregateState() ||
                logical.function.GetReturnType() == return_type),
             "the logical signature of sum can't be read back");
  UseSumNoOverflow(logical.function, type);
  function = std::move(logical.function);
  function.SetReturnType(return_type);
  return nullptr;
}

AggregateFunction MakeInternal(AggregateFunction function) {
  function.SetName("sum_no_overflow");
  function.SetBindCallback(SumNoOverflowBind);
  function.SetSerializeCallback(SumNoOverflowSerialize);
  function.SetDeserializeCallback(SumNoOverflowDeserialize);
  return function;
}

AggregateFunction GetSumAggregateNoOverflow(PhysicalType type) {
  switch (type) {
    case PhysicalType::INT32:
      return MakeInternal(MakeSum<SumState<int64_t>, int32_t, hugeint_t,
                                  SumOperation<RegularAdd>>(
        LogicalType::INTEGER, LogicalType::HUGEINT));
    case PhysicalType::INT64:
      return MakeInternal(MakeSum<SumState<int64_t>, int64_t, hugeint_t,
                                  SumOperation<RegularAdd>>(
        LogicalType::BIGINT, LogicalType::HUGEINT));
    default:
      SDB_UNREACHABLE();
  }
}

AggregateFunction GetSumAggregateNoOverflowDecimal() {
  AggregateFunction function({}, LogicalTypeId::DECIMAL, nullptr, nullptr,
                             nullptr, nullptr, nullptr,
                             FunctionNullHandling::DEFAULT_NULL_HANDLING);
  function.GetSignature().AddParameter("arg", LogicalTypeId::DECIMAL);
  return MakeInternal(std::move(function));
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
    UseSumNoOverflow(expr.FunctionMutable(), internal_type);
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
  auto function = [&] {
    switch (type) {
      case PhysicalType::BOOL:
        return MakeSum<SumState<int64_t>, bool, hugeint_t,
                       SumOperation<RegularAdd>>(LogicalType::BOOLEAN,
                                                 LogicalType::HUGEINT);
      case PhysicalType::INT16:
        return MakeSum<SumState<int64_t>, int16_t, hugeint_t,
                       SumOperation<RegularAdd>>(LogicalType::SMALLINT,
                                                 LogicalType::HUGEINT);
      case PhysicalType::INT32:
        return MakeSum<SumState<hugeint_t>, int32_t, hugeint_t,
                       SumToHugeintOperation>(LogicalType::INTEGER,
                                              LogicalType::HUGEINT);
      case PhysicalType::INT64:
        return MakeSum<SumState<hugeint_t>, int64_t, hugeint_t,
                       SumToHugeintOperation>(LogicalType::BIGINT,
                                              LogicalType::HUGEINT);
      case PhysicalType::INT128:
        return MakeSum<SumState<hugeint_t>, hugeint_t, hugeint_t,
                       SumOperation<CheckedAdd>>(LogicalType::HUGEINT,
                                                 LogicalType::HUGEINT);
      default:
        SDB_UNREACHABLE();
    }
  }();
  function.SetStatisticsCallback(SumPropagateStats);
  return function;
}

AggregateFunction GetDecimalSumAggregate(PhysicalType type) {
  using State = SumState<hugeint_t>;
  auto function = GetSumAggregate(type);
  if (type == PhysicalType::INT16) {
    return function;
  }
  const auto kernels = function.GetFrameKernels();
  function.SetStateFinalizeCallback(
    AggregateFunction::StateFinalize<State, hugeint_t, DecimalSumOperation>);
  const bool rows_can_overflow = type == PhysicalType::INT128;
  if (rows_can_overflow) {
    AggregateFunction::WireFrameKernels<
      AggregateUnaryFrameReader<State, hugeint_t, DecimalSumOperation>, State,
      hugeint_t, DecimalSumOperation>(function);
  } else {
    function.SetFrameKernels(*kernels);
    function.SetPlainStateValue<State>();
  }
  return function;
}

std::unique_ptr<FunctionData> BindDecimalSum(
  BindAggregateFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  auto decimal_type = input.GetArguments()[0]->GetReturnType();
  function.ReplaceImplementation(
    GetDecimalSumAggregate(decimal_type.InternalType()));
  function.SetName("sum");
  function.SetReturnType(LogicalType::DECIMAL(
    Decimal::MAX_WIDTH_DECIMAL, DecimalType::GetScale(decimal_type)));
  function.GetArguments()[0] = std::move(decimal_type);
  return nullptr;
}

struct BignumSumState final : FunctionLocalState {
  bignum::Stored<bignum::Addends> numbers;
};

struct BignumOperation {
  template<typename Input, typename State, typename Op>
  static void ConstantOperation(State& state, const Input& input,
                                AggregateUnaryInput& unary_input, idx_t count) {
    bignum::AddRepeated(unary_input.input.allocator, state, input, count);
  }

  template<typename Input, typename State, typename Op>
  static void Operation(State& state, const Input& input,
                        AggregateUnaryInput& unary_input) {
    bignum::Add(unary_input.input.allocator, state, input);
  }

  template<typename Input, typename State, typename Op>
  static void ClusteredOp(State& state, const Input* values,
                          AggregateUnaryInput& input, const sel_t* rows,
                          const SelectionVector& sel,
                          const ValidityMask& validity, idx_t begin,
                          idx_t end) {
    ForEachValidBlock<bignum::kRunRows>(
      rows, sel, validity, begin, end,
      [&](const sel_t* run, idx_t first, idx_t count) {
        bignum::SumRun(input.input.allocator, values, run, first, count, state);
      });
  }

  template<typename Input, typename State>
  static bool DictionaryOp(State& state, const Vector& vector,
                           const UnifiedVectorFormat& format,
                           AggregateInputData& input, const sel_t* rows,
                           idx_t count) {
    if (!input.update_state || !state.is_set) {
      return false;
    }
    auto& kept = *input.update_state;
    if (!kept) {
      kept = std::make_unique<BignumSumState>();
    }
    auto& numbers = downCast<BignumSumState>(*kept).numbers;
    if (!numbers.Decode(vector, format, count) || numbers.Entries().HasLong()) {
      return false;
    }
    numbers.Entries().AddTo(input.allocator, state, format.sel->data(), rows,
                            count);
    return true;
  }

  template<typename State, typename Op>
  static void Combine(const State& source, State& target,
                      AggregateInputData& input) {
    bignum::Merge(input.allocator, target, source);
  }

  template<typename Target, typename State>
  static void Finalize(State& state, Target& target,
                       AggregateFinalizeData& finalize_data) {
    if (!state.is_set) {
      finalize_data.ReturnNull();
    } else {
      target = bignum::Total(finalize_data.input.allocator, state);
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
  sum.AddFunction(MakeSum<SumState<uhugeint_t>, uhugeint_t, uhugeint_t,
                          SumOperation<CheckedAdd>>(LogicalType::UHUGEINT,
                                                    LogicalType::UHUGEINT));
  sum.AddFunction(
    MakeSum<SumState<double>, double, double, SumOperation<RegularAdd>>(
      LogicalType::DOUBLE, LogicalType::DOUBLE));
  sum.AddFunction(MakeSum<bignum::Sum, bignum_t, bignum_t, BignumOperation>(
    LogicalType::BIGNUM, LogicalType::BIGNUM));
  sum.AddFunction(MakeSum<SumState<interval_t>, interval_t, interval_t,
                          SumOperation<CheckedAdd>>(LogicalType::INTERVAL,
                                                    LogicalType::INTERVAL));
  return sum;
}

AggregateFunction CountIfFun::GetFunction() {
  auto function = MakeSum<int64_t, bool, hugeint_t, CountIfOperation>(
    LogicalType::BOOLEAN, LogicalType::HUGEINT);
  function.SetStatisticsCallback(CountIfPropagateStats);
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
  return MakeSum<KahanSumState, double, double, KahanSumOperation>(
    LogicalType::DOUBLE, LogicalType::DOUBLE);
}

}  // namespace duckdb
