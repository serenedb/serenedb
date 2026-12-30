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

#include <absl/base/prefetch.h>

#include <array>
#include <bit>
#include <span>

#include "iresearch/runtime/config.hpp"
#include "iresearch/types/null_value.hpp"
#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/aggregate/distributive_function_utils.hpp"
#include "server/function/aggregate/minmax_n_helpers.hpp"
#include "server/function/aggregate/operators.hpp"
#include "server/function/aggregate/sort_key_helpers.hpp"
#include "server/function/aggregate_state_layout.hpp"
#include "server/function/binder.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/parser/expression/function.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression_binder.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {
namespace {

template<typename T>
struct MinMaxState {
  using value_type = T;
  //! The value is exported with the aggregate's return type (e.g. DATE or UUID
  //! instead of the physical type)
  using STATE_TYPE = OptionalStateType<StateTypedValue<T, StateReturnType>>;
  T value;
  bool is_set;
};

template<typename T, typename OP>
AggregateFunction GetPlainMinMax(const LogicalType& type) {
  AggregateFunction function =
    AggregateFunction::UnaryAggregate<MinMaxState<T>, T, T, OP>(type, type);
  function.SetPlainStateValue<MinMaxState<T>>();
  return function;
}

template<typename OP>
static AggregateFunction GetUnaryAggregate(const LogicalType& type) {
  if (type.id() == LogicalTypeId::TIME_TZ) {
    return GetPlainMinMax<dtime_tz_t, OP>(type);
  }
  switch (type.InternalType()) {
    case PhysicalType::BOOL:
      return GetPlainMinMax<int8_t, OP>(type);
    case PhysicalType::INT8:
      return GetPlainMinMax<int8_t, OP>(type);
    case PhysicalType::INT16:
      return GetPlainMinMax<int16_t, OP>(type);
    case PhysicalType::INT32:
      return GetPlainMinMax<int32_t, OP>(type);
    case PhysicalType::INT64:
      return GetPlainMinMax<int64_t, OP>(type);
    case PhysicalType::UINT8:
      return GetPlainMinMax<uint8_t, OP>(type);
    case PhysicalType::UINT16:
      return GetPlainMinMax<uint16_t, OP>(type);
    case PhysicalType::UINT32:
      return GetPlainMinMax<uint32_t, OP>(type);
    case PhysicalType::UINT64:
      return GetPlainMinMax<uint64_t, OP>(type);
    case PhysicalType::INT128:
      return GetPlainMinMax<hugeint_t, OP>(type);
    case PhysicalType::UINT128:
      return GetPlainMinMax<uhugeint_t, OP>(type);
    case PhysicalType::FLOAT:
      return GetPlainMinMax<float, OP>(type);
    case PhysicalType::DOUBLE:
      return GetPlainMinMax<double, OP>(type);
    case PhysicalType::INTERVAL:
      return GetPlainMinMax<interval_t, OP>(type);
    default:
      throw InternalException("Unimplemented type for min/max aggregate");
  }
}

struct MinMaxBase {
  static constexpr bool PLAIN_STATE = true;

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput& unary_input, idx_t count) {
    OP::template Operation<INPUT_TYPE, STATE, OP>(state, input, unary_input);
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput& unary_input) {
    if (!state.is_set) {
      OP::template Assign<INPUT_TYPE, STATE>(state, input, unary_input.input);
      state.is_set = true;
    } else {
      OP::template Execute<INPUT_TYPE, STATE>(state, input, unary_input.input);
    }
  }

  static bool IgnoreNull() { return true; }
};

template<typename REDUCE_OP>
struct NumericMinMaxBase : public MinMaxBase, public ClusteredStateCopy {
  template<typename INPUT_TYPE, typename STATE>
  static void Assign(STATE& state, INPUT_TYPE input, AggregateInputData&) {
    state.value = input;
  }

  template<typename INPUT_TYPE, typename STATE>
  static void UpdateClusteredLocal(STATE& local, const INPUT_TYPE& input) {
    if (!local.is_set) {
      local.value = input;
      local.is_set = true;
    } else {
      local.value =
        REDUCE_OP::template Operation<INPUT_TYPE>(local.value, input);
    }
  }

  template<typename INPUT_TYPE, typename STATE>
  static void UpdateClusteredLocal(STATE& local, const INPUT_TYPE& input,
                                   idx_t count) {
    if (count != 0) {
      UpdateClusteredLocal(local, input);
    }
  }
  template<typename INPUT_TYPE, typename STATE>
  static void Execute(STATE& state, INPUT_TYPE input, AggregateInputData&) {
    state.value = REDUCE_OP::template Operation<INPUT_TYPE>(state.value, input);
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

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&) {
    if (!source.is_set) {
      return;
    }
    if (!target.is_set) {
      target = source;
    } else {
      using value_type = decltype(target.value);
      target.value =
        REDUCE_OP::template Operation<value_type>(target.value, source.value);
    }
  }

  template<typename STATE, typename OP>
  static void RepeatedCombine(const STATE& source, STATE& target,
                              AggregateInputData& input, idx_t count) {
    if (count == 0) {
      return;
    }
    Combine<STATE, OP>(source, target, input);
  }
};

using MinOperation = NumericMinMaxBase<Min>;
using MaxOperation = NumericMinMaxBase<Max>;

//! Shared state layout for both MinMaxStringState and MinMaxSortKeyState.
//! Stores a string_t value (regular string or sort key blob) with power-of-two
//! allocation reuse.
struct BaseMinMaxStringState {
  string_t value;
  bool is_set;
  uint32_t alloc_size;

  void Assign(string_t input, AggregateInputData& input_data) {
    if (input.IsInlined() || input_data.borrow_strings) {
      value = input;
      alloc_size = 0;
    } else {
      auto len = input.GetSize();
      char* ptr;
      if (alloc_size >= len) {
        ptr = value.GetDataWriteable();
      } else {
        alloc_size =
          std::min(std::bit_ceil(uint64_t{len}), string_t::MAX_STRING_SIZE);
        ptr = char_ptr_cast(input_data.allocator.Allocate(alloc_size));
      }
      memcpy(ptr, input.GetData(), len);
      value = string_t(ptr, UnsafeNumericCast<uint32_t>(len));
    }
  }
};

struct MinMaxStringState : BaseMinMaxStringState {
  uint64_t best_number;

  //! The value is exported with the aggregate's return type - it can be e.g. a
  //! VARCHAR, BLOB or BIT value
  using STATE_TYPE = OptionalStateType<StateString<StateReturnType>>;
};

struct StringMinMaxBase : public MinMaxBase {
  template<typename INPUT_TYPE, typename STATE>
  static void Assign(STATE& state, INPUT_TYPE input,
                     AggregateInputData& input_data) {
    state.Assign(input, input_data);
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (!state.is_set) {
      finalize_data.ReturnNull();
    } else {
      target = StringVector::CopyBlob(finalize_data.result, state.value);
    }
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target,
                      AggregateInputData& input_data) {
    if (!source.is_set) {
      // source is NULL, nothing to do
      return;
    }
    if (!target.is_set) {
      // target is NULL, use source value directly
      Assign(target, source.value, input_data);
      target.is_set = true;
    } else {
      OP::template Execute<string_t, STATE>(target, source.value, input_data);
    }
  }

  template<typename STATE, typename OP>
  static void RepeatedCombine(const STATE& source, STATE& target,
                              AggregateInputData& input, idx_t count) {
    if (count == 0) {
      return;
    }
    Combine<STATE, OP>(source, target, input);
  }
};

template<bool LOWEST>
class RankedTexts {
 public:
  struct Candidate {
    MinMaxStringState* state;
    uint32_t rank;
  };
  using Candidates = std::array<Candidate, STANDARD_VECTOR_SIZE>;

  RankedTexts(const Vector& texts, Candidates& candidates)
    : _dictionary{DictionaryVector::Child(texts)},
      _entries{DictionaryVector::SelVector(texts).data()},
      _last{static_cast<uint32_t>(_dictionary.size() - 1)},
      _first_number{LOWEST ? DictionaryVector::FirstNumber(texts) + 1
                           : -(DictionaryVector::FirstNumber(texts) + _last)},
      _candidates{candidates.data()} {}

  uint32_t Rank(idx_t row) const { return RankOf(_entries[row]); }

  uint32_t BestRank(const sel_t* rows, idx_t count) const {
    auto best = RankOf(NULL_ENTRY);
    for (idx_t i = 0; i < count; ++i) {
      best = Min::Operation(best, Rank(rows ? rows[i] : i));
    }
    return best;
  }

  void Offer(MinMaxStringState& state, uint32_t rank) {
    if (state.best_number - _first_number > rank &&
        rank != RankOf(NULL_ENTRY)) {
      state.best_number = _first_number + rank;
      _candidates[_count++] = {&state, rank};
    }
  }

  template<typename OP>
  void LookUp(AggregateInputData& input_data) const {
    const auto texts = FlatVector::GetData<string_t>(_dictionary);
    const std::span best{_candidates, _count};
    for (const auto& [state, rank] : best) {
      absl::PrefetchToLocalCache(texts[EntryAt(rank)].GetData());
      absl::PrefetchToLocalCache(state->value.GetData());
    }
    AggregateUnaryInput input{input_data, FlatVector::Validity(_dictionary)};
    for (const auto& [state, rank] : best) {
      if (state->best_number == _first_number + rank) {
        OP::template Operation<string_t, MinMaxStringState, OP>(
          *state, texts[EntryAt(rank)], input);
      }
    }
  }

 private:
  static constexpr sel_t NULL_ENTRY = 0;

  uint32_t RankOf(sel_t entry) const {
    return LOWEST ? entry - 1 : _last - entry;
  }
  sel_t EntryAt(uint32_t rank) const {
    return LOWEST ? rank + 1 : _last - rank;
  }

  const Vector& _dictionary;
  const sel_t* _entries;
  uint32_t _last;
  uint64_t _first_number;
  Candidate* _candidates;
  idx_t _count = 0;
};

template<typename COMPARE>
struct StringMinMaxOperation : public StringMinMaxBase {
  using Texts = RankedTexts<std::is_same_v<COMPARE, LessThan>>;

  template<typename INPUT_TYPE, typename STATE>
  static void Execute(STATE& state, INPUT_TYPE input,
                      AggregateInputData& input_data) {
    if (COMPARE::template Operation<INPUT_TYPE>(input, state.value)) {
      Assign(state, input, input_data);
    }
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ClusteredOp(STATE& state, const INPUT_TYPE* texts,
                          AggregateUnaryInput& input, const sel_t* rows,
                          const SelectionVector& entries,
                          const ValidityMask& validity, idx_t begin,
                          idx_t end) {
    for (auto i = begin; i < end; ++i) {
      const auto entry = entries.get_index(rows ? rows[i] : i);
      if (validity.RowIsValid(entry)) {
        OP::template Operation<INPUT_TYPE, STATE, OP>(state, texts[entry],
                                                      input);
      }
    }
  }

  static void Update(Vector inputs[], AggregateInputData& input_data,
                     idx_t input_count, Vector& states, idx_t count) {
    if (DictionaryVector::FirstNumber(inputs[0]) == 0) {
      AggregateFunction::UnaryScatterUpdate<MinMaxStringState, string_t,
                                            StringMinMaxOperation>(
        inputs, input_data, input_count, states, count);
      return;
    }
    states.Flatten();
    const auto groups = FlatVector::GetData<MinMaxStringState*>(states);
    typename Texts::Candidates candidates;
    Texts texts{inputs[0], candidates};
    for (idx_t row = 0; row < count; ++row) {
      texts.Offer(*groups[row], texts.Rank(row));
    }
    texts.template LookUp<StringMinMaxOperation>(input_data);
  }

  static void ClusterUpdate(Vector inputs[], AggregateInputData& input_data,
                            idx_t input_count, const ClusteredAggr& clustered,
                            idx_t count) {
    if (DictionaryVector::FirstNumber(inputs[0]) == 0) {
      AggregateFunction::UnaryClusterUpdate<MinMaxStringState, string_t,
                                            StringMinMaxOperation>(
        inputs, input_data, input_count, clustered, count);
      return;
    }
    typename Texts::Candidates candidates;
    Texts texts{inputs[0], candidates};
    for (const auto& run : clustered.runs()) {
      texts.Offer(*reinterpret_cast<MinMaxStringState*>(run.state),
                  texts.BestRank(run.sel, run.count));
    }
    texts.template LookUp<StringMinMaxOperation>(input_data);
  }
};

using MinOperationString = StringMinMaxOperation<LessThan>;
using MaxOperationString = StringMinMaxOperation<GreaterThan>;

template<OrderType ORDER_TYPE_TEMPLATED>
struct VectorMinMaxBase {
  static constexpr OrderType ORDER_TYPE = ORDER_TYPE_TEMPLATED;

  static bool IgnoreNull() { return true; }

  template<typename INPUT_TYPE, typename STATE>
  static void Assign(STATE& state, INPUT_TYPE input,
                     AggregateInputData& input_data) {
    state.Assign(input, input_data);
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Execute(STATE& state, INPUT_TYPE input,
                      AggregateInputData& input_data) {
    if (!state.is_set) {
      Assign(state, input, input_data);
      state.is_set = true;
      return;
    }
    if (LessThan::Operation<INPUT_TYPE>(input, state.value)) {
      Assign(state, input, input_data);
    }
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target,
                      AggregateInputData& input_data) {
    if (!source.is_set) {
      // source is NULL, nothing to do
      return;
    }
    OP::template Execute<string_t, STATE, OP>(target, source.value, input_data);
  }

  template<typename STATE, typename OP>
  static void RepeatedCombine(const STATE& source, STATE& target,
                              AggregateInputData& input, idx_t count) {
    if (count == 0) {
      return;
    }
    Combine<STATE, OP>(source, target, input);
  }

  template<typename STATE>
  static void Finalize(STATE& state, AggregateFinalizeData& finalize_data) {
    if (!state.is_set) {
      finalize_data.ReturnNull();
    } else {
      CreateSortKeyHelpers::DecodeSortKey(
        state.value, finalize_data.result, finalize_data.result_idx,
        OrderModifiers(ORDER_TYPE, OrderByNullType::NULLS_LAST));
    }
  }

  static std::unique_ptr<FunctionData> Bind(BindAggregateFunctionInput& input) {
    auto& function = input.GetBoundFunction();
    auto& arguments = input.GetArguments();
    function.GetArguments()[0] = arguments[0]->GetReturnType();
    function.SetReturnType(arguments[0]->GetReturnType());
    return nullptr;
  }
};

struct MinOperationVector : VectorMinMaxBase<OrderType::ASCENDING> {};

struct MaxOperationVector : VectorMinMaxBase<OrderType::DESCENDING> {};

template<OrderType ORDER>
struct MinMaxSortKeyState : BaseMinMaxStringState {
  using STATE_TYPE = OptionalStateType<StateSortKey<StateReturnType, ORDER>>;
};

template<typename OP>
static AggregateFunction GetMinMaxFunction(const LogicalType& type) {
  using STATE = MinMaxSortKeyState<OP::ORDER_TYPE>;
  auto result = AggregateFunction(
    {type}, LogicalType::BLOB, AggregateFunction::StateSize<STATE>,
    AggregateFunction::StateInitialize<STATE, OP>,
    AggregateSortKeyHelpers::UnaryUpdate<STATE, OP, OP::ORDER_TYPE, false>,
    AggregateFunction::StateCombine<STATE, OP>,
    AggregateFunction::StateVoidFinalize<STATE, OP>,
    FunctionNullHandling::DEFAULT_NULL_HANDLING, nullptr, OP::Bind);
  AggregateFunction::WireStructStateType<STATE>(result);
  return result;
}

template<typename OP, typename OP_STRING, typename OP_VECTOR>
static AggregateFunction GetMinMaxOperator(const LogicalType& type) {
  auto internal_type = type.InternalType();
  switch (internal_type) {
    case PhysicalType::VARCHAR: {
      auto function =
        AggregateFunction::UnaryAggregate<MinMaxStringState, string_t, string_t,
                                          OP_STRING>(
          type, type, FunctionNullHandling::DEFAULT_NULL_HANDLING,
          OP_STRING::Update);
      function.SetStateClusterUpdateCallback(OP_STRING::ClusterUpdate);
      return function;
    }
    case PhysicalType::LIST:
    case PhysicalType::STRUCT:
    case PhysicalType::ARRAY:
      return GetMinMaxFunction<OP_VECTOR>(type);
    default:
      return GetUnaryAggregate<OP>(type);
  }
}

template<typename OP, typename OP_STRING, typename OP_VECTOR>
std::unique_ptr<FunctionData> BindMinMax(BindAggregateFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  FunctionBinder::DropDomain(context, arguments[0]);
  auto input_type = arguments[0]->GetReturnType();

  // The generic non-VARCHAR collation path is not ready yet (see internal
  // #8704). BIT and nested types use explicit binary-comparable keys so min/max
  // follows the same logical order as comparisons and ORDER BY.
  const auto varchar_collation =
    input_type.id() == LogicalTypeId::VARCHAR &&
    (!StringType::GetCollation(input_type).empty() ||
     !Settings::Get<DefaultCollationSetting>(context).empty());
  const auto collation = input_type.id() == LogicalTypeId::BIT ||
                         varchar_collation || input_type.IsNested();
  auto collated_arg = collation ? arguments[0]->Copy() : nullptr;
  if (collation && ExpressionBinder::PushCollation(
                     context, collated_arg, collated_arg->GetReturnType())) {
    // If aggr function is min/max and uses collations, replace bound_function
    // with arg_min/arg_max to make sure the result's correctness.
    std::vector<LogicalType> types{arguments[0]->GetReturnType(),
                                   collated_arg->GetReturnType()};
    function.ReplaceImplementation(*GetBuiltinAggregateFunction(
      context, absl::StrCat("arg_", function.GetName()), types));
    function.SetSingleValueIdentity(true);

    // Bind function like arg_min/arg_max.
    arguments.push_back(std::move(collated_arg));
    function.GetArguments()[0] = arguments[0]->GetReturnType();
    function.GetArguments()[1] = arguments[1]->GetReturnType();
    function.SetReturnType(arguments[0]->GetReturnType());
    return std::make_unique<ArgMinMaxFunctionData>();
  }

  if (input_type.id() == LogicalTypeId::UNKNOWN) {
    throw ParameterNotResolvedException();
  }
  auto name = function.GetName();

  auto state_export_type = function.GetStateTypeCallback();
  auto minmax_func = GetMinMaxOperator<OP, OP_STRING, OP_VECTOR>(input_type);

  if (state_export_type) {
    minmax_func.SetStructStateExport(state_export_type);
  }
  minmax_func.SetName(std::move(name));
  minmax_func.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
  minmax_func.SetDistinctDependent(
    AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT);
  minmax_func.SetSingleValueIdentity(true);
  minmax_func.SetStatisticsCallback(
    AggregateFunction::PropagateInputValueStats);

  auto expr = minmax_func.Bind(context, std::move(arguments));
  arguments = std::move(expr->GetChildrenMutable());

  function.ReplaceImplementation(expr->Function());
  return std::move(expr->BindInfoMutable());
}

//! BindMinMax replaces a collated min/max with arg_min/arg_max over the
//! collation key, so the bound call has one more argument than the definition
//! and must be rendered under the replacement's own name
static std::unique_ptr<FunctionExpression> MinMaxUnbind(
  AggregateFunctionUnbindInput& input) {
  auto& function = input.expression.Function();
  const auto arguments = function.GetLogicalArguments().size();
  const bool replaced = input.children.size() == arguments + 1;
  if (!replaced && input.children.size() != arguments) {
    return nullptr;
  }
  return FunctionExpression::Builtin(
    replaced ? function.GetName() : function.GetDefinition()->name,
    std::move(input.children), sdb::catalog::Kind::Aggregate);
}

template<typename OP, typename OP_STRING, typename OP_VECTOR>
AggregateFunction GetMinMaxOperator(const std::string& name) {
  AggregateFunction fun(Identifier(name), {}, LogicalType::ANY, nullptr,
                        nullptr, nullptr, nullptr, nullptr, nullptr,
                        BindMinMax<OP, OP_STRING, OP_VECTOR>);
  fun.GetSignature().AddParameter("arg", LogicalTypeId::ANY);
  fun.SetUnbindCallback(MinMaxUnbind);
  return fun;
}

}  // namespace

AggregateFunction MinFunction::GetFunction() {
  return GetMinMaxOperator<MinOperation, MinOperationString,
                           MinOperationVector>("min");
}

AggregateFunction MaxFunction::GetFunction() {
  return GetMinMaxOperator<MaxOperation, MaxOperationString,
                           MaxOperationVector>("max");
}

//---------------------------------------------------
// MinMaxN
//---------------------------------------------------
namespace {

template<typename A, typename COMPARATOR>
struct MinMaxNState {
  using VAL_TYPE = A;

  BestNValues<typename VAL_TYPE::TYPE, NoValue, COMPARATOR> best;
};

template<typename STATE>
struct MinMaxNRows {
  MinMaxNRows(Vector inputs[], AggregateInputData& aggr_input)
    : allocator(aggr_input.allocator) {
    STATE::VAL_TYPE::PrepareData(inputs[0], extra_state, values, true);
    inputs[1].ToUnifiedFormat(counts);
  }

  void Insert(STATE& state, const idx_t row) {
    const auto idx = values.sel->get_index(row);
    if (!values.validity.RowIsValid(idx)) {
      return;
    }
    if (!state.best.IsInitialized()) {
      MinMaxNOperation::InitializeState(state, counts, row, "MIN/MAX");
    }
    const auto value = STATE::VAL_TYPE::Create(values, idx);
    if (!state.best.Rejects(value)) {
      state.best.Insert(allocator, value);
    }
  }

  ArenaAllocator& allocator;
  typename STATE::VAL_TYPE::EXTRA_STATE extra_state =
    STATE::VAL_TYPE::CreateExtraState();
  UnifiedVectorFormat values;
  UnifiedVectorFormat counts;
};

template<typename VAL_TYPE, typename COMPARATOR>
void SpecializeMinMaxNFunction(BoundAggregateFunction& function) {
  using STATE = MinMaxNState<VAL_TYPE, COMPARATOR>;
  MinMaxNOperation::SetCallbacks<STATE, MinMaxNRows<STATE>>(function);
}

template<typename COMPARATOR>
void SpecializeMinMaxNFunction(PhysicalType arg_type,
                               BoundAggregateFunction& function) {
  switch (arg_type) {
    case PhysicalType::VARCHAR:
      SpecializeMinMaxNFunction<MinMaxStringValue, COMPARATOR>(function);
      break;
    case PhysicalType::BOOL:
      SpecializeMinMaxNFunction<MinMaxFixedValue<bool>, COMPARATOR>(function);
      break;
    case PhysicalType::INT8:
      SpecializeMinMaxNFunction<MinMaxFixedValue<int8_t>, COMPARATOR>(function);
      break;
    case PhysicalType::INT16:
      SpecializeMinMaxNFunction<MinMaxFixedValue<int16_t>, COMPARATOR>(
        function);
      break;
    case PhysicalType::INT32:
      SpecializeMinMaxNFunction<MinMaxFixedValue<int32_t>, COMPARATOR>(
        function);
      break;
    case PhysicalType::INT64:
      SpecializeMinMaxNFunction<MinMaxFixedValue<int64_t>, COMPARATOR>(
        function);
      break;
    case PhysicalType::INT128:
      SpecializeMinMaxNFunction<MinMaxFixedValue<hugeint_t>, COMPARATOR>(
        function);
      break;
    case PhysicalType::UINT8:
      SpecializeMinMaxNFunction<MinMaxFixedValue<uint8_t>, COMPARATOR>(
        function);
      break;
    case PhysicalType::UINT16:
      SpecializeMinMaxNFunction<MinMaxFixedValue<uint16_t>, COMPARATOR>(
        function);
      break;
    case PhysicalType::UINT32:
      SpecializeMinMaxNFunction<MinMaxFixedValue<uint32_t>, COMPARATOR>(
        function);
      break;
    case PhysicalType::UINT64:
      SpecializeMinMaxNFunction<MinMaxFixedValue<uint64_t>, COMPARATOR>(
        function);
      break;
    case PhysicalType::UINT128:
      SpecializeMinMaxNFunction<MinMaxFixedValue<uhugeint_t>, COMPARATOR>(
        function);
      break;
    case PhysicalType::FLOAT:
      SpecializeMinMaxNFunction<MinMaxFixedValue<float>, COMPARATOR>(function);
      break;
    case PhysicalType::DOUBLE:
      SpecializeMinMaxNFunction<MinMaxFixedValue<double>, COMPARATOR>(function);
      break;
    default:
      SpecializeMinMaxNFunction<MinMaxFallbackValue, COMPARATOR>(function);
      break;
  }
}

template<typename COMPARATOR>
std::unique_ptr<FunctionData> MinMaxNBind(BindAggregateFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  for (const auto& arg : arguments) {
    if (arg->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
      throw ParameterNotResolvedException();
    }
  }
  FunctionBinder::DropDomain(context, arguments[0]);
  const auto arg_type = arguments[0]->GetReturnType();
  std::unique_ptr<Expression> collation_probe =
    std::make_unique<BoundReferenceExpression>(arg_type, storage_t(0));
  if (ExpressionBinder::PushCollation(context, collation_probe, arg_type)) {
    std::vector<LogicalType> types{arguments[0]->GetReturnType(),
                                   arguments[0]->GetReturnType(),
                                   arguments[1]->GetReturnType()};
    auto collated_function = GetBuiltinAggregateFunction(
      context, absl::StrCat("arg_", function.GetName()), types);

    std::vector<std::unique_ptr<Expression>> collated_arguments;
    collated_arguments.reserve(3);
    collated_arguments.push_back(arguments[0]->Copy());
    collated_arguments.push_back(std::move(arguments[0]));
    collated_arguments.push_back(std::move(arguments[1]));
    FunctionBinder function_binder(context);
    auto expr = function_binder.BindAggregateFunction(
      std::move(collated_function), std::move(collated_arguments));
    arguments = std::move(expr->GetChildrenMutable());
    function.ReplaceImplementation(expr->Function());
    return std::move(expr->BindInfoMutable());
  }

  const auto val_type = arguments[0]->GetReturnType().InternalType();

  // Specialize the function based on the input types
  SpecializeMinMaxNFunction<COMPARATOR>(val_type, function);

  function.SetReturnType(LogicalType::LIST(arguments[0]->GetReturnType()));
  return nullptr;
}

template<typename COMPARATOR>
AggregateFunction GetMinMaxNFunction() {
  AggregateFunction fun({}, LogicalType::LIST(LogicalType::ANY), nullptr,
                        nullptr, nullptr, nullptr, nullptr,
                        FunctionNullHandling::DEFAULT_NULL_HANDLING, nullptr,
                        MinMaxNBind<COMPARATOR>, nullptr);
  fun.GetSignature()
    .AddParameter("arg", LogicalTypeId::ANY)
    .AddParameter("n", LogicalType::BIGINT);
  fun.SetUnbindCallback(MinMaxUnbind);
  return fun;
}

}  // namespace
//---------------------------------------------------
// Function Registration
//---------------------------------------------------s
AggregateFunctionSet MinFun::GetFunctions() {
  AggregateFunctionSet min("min");
  min.AddFunction(MinFunction::GetFunction());
  min.AddFunction(GetMinMaxNFunction<LessThan>());
  return min;
}

AggregateFunctionSet MaxFun::GetFunctions() {
  AggregateFunctionSet max("max");
  max.AddFunction(MaxFunction::GetFunction());
  max.AddFunction(GetMinMaxNFunction<GreaterThan>());
  return max;
}

}  // namespace duckdb
