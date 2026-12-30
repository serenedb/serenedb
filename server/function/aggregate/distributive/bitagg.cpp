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

#include <utility>

#include "iresearch/types/bit.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/aggregate/distributive_function_utils.hpp"
#include "server/function/aggregate/executor.hpp"
#include "server/function/aggregate/operators.hpp"
#include "server/function/aggregate_state_layout.hpp"

namespace duckdb {
namespace {

template<typename T>
struct BitState {
  using value_type = T;
  using STATE_TYPE = OptionalStateType<StateTypedValue<T, StateReturnType>>;
  T value;
  bool is_set;
};

template<typename T>
using BitStateOf =
  BitState<std::conditional_t<sizeof(T) == sizeof(hugeint_t), T,
                              typename MakeUnsigned<T>::type>>;

struct BitwiseOperation {
  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput&) {
    if (!state.is_set) {
      OP::template Assign<INPUT_TYPE>(state, input);
      state.is_set = true;
    } else {
      OP::template Execute<INPUT_TYPE>(state, input);
    }
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput& unary_input, idx_t count) {
    OP::template Operation<INPUT_TYPE, STATE, OP>(state, input, unary_input);
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&) {
    if (!source.is_set) {
      // source is NULL, nothing to do.
      return;
    }
    if (!target.is_set) {
      // target is NULL, use source value directly.
      OP::template Assign<typename STATE::value_type>(target, source.value);
      target.is_set = true;
    } else {
      OP::template Execute<typename STATE::value_type>(target, source.value);
    }
  }

  template<typename INPUT_TYPE, typename STATE>
  static void Assign(STATE& state, INPUT_TYPE input) {
    state.value = typename STATE::value_type(input);
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (!state.is_set) {
      finalize_data.ReturnNull();
    } else {
      target = T(state.value);
    }
  }

  static bool IgnoreNull() { return true; }
};

template<typename OP>
struct
  NumericBitwiseOperation  // NOLINT(bugprone-crtp-constructor-accessibility)
  : public BitwiseOperation,
    public ClusteredStateCopy {
  static constexpr bool PLAIN_STATE = true;

  template<typename INPUT_TYPE, typename STATE>
  static void UpdateClusteredLocal(STATE& local, const INPUT_TYPE& input) {
    if (!local.is_set) {
      Assign(local, input);
      local.is_set = true;
    } else {
      OP::template Execute<INPUT_TYPE>(local, input);
    }
  }

  template<typename INPUT_TYPE, typename STATE>
  static void UpdateClusteredLocal(STATE& local, const INPUT_TYPE& input,
                                   idx_t count) {
    if (count != 0) {
      UpdateClusteredLocal(local, input);
    }
  }
};

template<typename OP>
struct SimpleBitwiseOperation
  : public NumericBitwiseOperation<SimpleBitwiseOperation<OP>> {
  template<typename INPUT_TYPE, typename STATE>
  static void Execute(STATE& state, INPUT_TYPE input) {
    state.value = OP::template Operation<typename STATE::value_type>(
      state.value, typename STATE::value_type(input));
  }
};

using BitAndOperation = SimpleBitwiseOperation<BitAnd>;
using BitOrOperation = SimpleBitwiseOperation<BitOr>;

constexpr idx_t StepsOf(idx_t count) { return count == 0 ? 0 : 2 - count % 2; }

template<typename Base>
struct XorOperation : public Base {
  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput& unary_input, idx_t count) {
    for (idx_t i = 0; i < StepsOf(count); i++) {
      OP::template Operation<INPUT_TYPE, STATE, OP>(state, input, unary_input);
    }
  }

  template<typename STATE, typename OP>
  static void RepeatedCombine(const STATE& source, STATE& target,
                              AggregateInputData& input, idx_t count) {
    for (idx_t i = 0; i < StepsOf(count); i++) {
      OP::template Combine<STATE, OP>(source, target, input);
    }
  }
};

struct BitXorOperation
  : public XorOperation<NumericBitwiseOperation<BitXorOperation>> {
  using NumericBitwiseOperation<BitXorOperation>::UpdateClusteredLocal;

  template<typename INPUT_TYPE, typename STATE>
  static void Execute(STATE& state, INPUT_TYPE input) {
    state.value = BitXor::template Operation<typename STATE::value_type>(
      state.value, typename STATE::value_type(input));
  }

  template<typename INPUT_TYPE, typename STATE>
  static void UpdateClusteredLocal(STATE& local, const INPUT_TYPE& input,
                                   idx_t count) {
    for (idx_t i = 0; i < StepsOf(count); i++) {
      UpdateClusteredLocal(local, input);
    }
  }
};

using BitStringState = BitState<string_t>;

struct BitStringBitwiseOperation : public BitwiseOperation {
  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput& unary_input) {
    if (!state.is_set) {
      OP::template Assign<INPUT_TYPE>(state, input, unary_input.input);
      state.is_set = true;
    } else {
      OP::template Execute<INPUT_TYPE>(state, input);
    }
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target,
                      AggregateInputData& aggr_input_data) {
    if (!source.is_set) {
      // source is NULL, nothing to do.
      return;
    }
    if (!target.is_set) {
      // target is NULL, use source value directly.
      OP::template Assign<typename STATE::value_type>(target, source.value,
                                                      aggr_input_data);
      target.is_set = true;
    } else {
      OP::template Execute<typename STATE::value_type>(target, source.value);
    }
  }

  template<typename INPUT_TYPE, typename STATE>
  static void Assign(STATE& state, INPUT_TYPE input,
                     AggregateInputData& aggr_input_data) {
    D_ASSERT(state.is_set == false);
    if (input.IsInlined()) {
      state.value = input;
    } else {  // non-inlined string, need to allocate space for it
      auto len = input.GetSize();
      auto ptr = aggr_input_data.allocator.Allocate(len);
      memcpy(ptr, input.GetData(), len);
      state.value =
        string_t(char_ptr_cast(ptr), UnsafeNumericCast<uint32_t>(len));
    }
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (!state.is_set) {
      finalize_data.ReturnNull();
    } else {
      target = finalize_data.ReturnString(state.value);
    }
  }
};

struct BitStringAndOperation : public BitStringBitwiseOperation {
  template<typename INPUT_TYPE, typename STATE>
  static void Execute(STATE& state, INPUT_TYPE input) {
    Bit::Bitwise<std::bit_and<>, "AND">(input, state.value, state.value);
  }
};

struct BitStringOrOperation : public BitStringBitwiseOperation {
  template<typename INPUT_TYPE, typename STATE>
  static void Execute(STATE& state, INPUT_TYPE input) {
    Bit::Bitwise<std::bit_or<>, "OR">(input, state.value, state.value);
  }
};

struct BitStringXorOperation : public XorOperation<BitStringBitwiseOperation> {
  template<typename INPUT_TYPE, typename STATE>
  static void Execute(STATE& state, INPUT_TYPE input) {
    Bit::Bitwise<std::bit_xor<>, "XOR">(input, state.value, state.value);
  }
};

template<typename OP, typename STRING_OP>
AggregateFunctionSet BitAggregates(AggregateDistinctDependent dependent) {
  AggregateFunctionSet result;
  const auto add = [&](AggregateFunction function) {
    function.SetDistinctDependent(dependent);
    result.AddFunction(std::move(function));
  };
  for (const auto& type : LogicalType::Integral()) {
    add(irs::Resolve<IntegralTypes>(type.InternalType(), [&]<typename T> {
      return AggregateFunction::UnaryAggregate<BitStateOf<T>, T, T, OP>(
        type, type, "arg");
    }));
  }
  add(AggregateFunction::UnaryAggregate<BitStringState, string_t, string_t,
                                        STRING_OP>(LogicalType::BIT,
                                                   LogicalType::BIT, "arg"));
  return result;
}

}  // namespace

AggregateFunctionSet BitAndFun::GetFunctions() {
  return BitAggregates<BitAndOperation, BitStringAndOperation>(
    AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT);
}

AggregateFunctionSet BitOrFun::GetFunctions() {
  return BitAggregates<BitOrOperation, BitStringOrOperation>(
    AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT);
}

AggregateFunctionSet BitXorFun::GetFunctions() {
  return BitAggregates<BitXorOperation, BitStringXorOperation>(
    AggregateDistinctDependent::DISTINCT_DEPENDENT);
}

}  // namespace duckdb
