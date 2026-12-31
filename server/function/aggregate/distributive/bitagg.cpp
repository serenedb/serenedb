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
struct NumericBitwiseOperation : public BitwiseOperation,
                                 public ClusteredStateCopy {
  static constexpr bool PLAIN_STATE = true;

  template<typename T>
  static T InsteadOfNull(T taken) {
    return std::is_same_v<OP, BitXor> ? T(0) : taken;
  }

  template<typename INPUT_TYPE, typename STATE>
  static void Execute(STATE& state, INPUT_TYPE input) {
    state.value = OP::template Operation<typename STATE::value_type>(
      state.value, typename STATE::value_type(input));
  }
};

using BitAndOperation = NumericBitwiseOperation<BitAnd>;
using BitOrOperation = NumericBitwiseOperation<BitOr>;

constexpr idx_t StepsOf(idx_t count) { return count == 0 ? 0 : 2 - count % 2; }

struct BitXorOperation : public NumericBitwiseOperation<BitXor> {
  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput& unary_input, idx_t count) {
    for (idx_t i = 0; i < StepsOf(count); i++) {
      Operation<INPUT_TYPE, STATE, OP>(state, input, unary_input);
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

struct BitStringXorOperation : public BitStringBitwiseOperation {
  template<typename INPUT_TYPE, typename STATE>
  static void Execute(STATE& state, INPUT_TYPE input) {
    Bit::Bitwise<std::bit_xor<>, "XOR">(input, state.value, state.value);
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput& unary_input, idx_t count) {
    for (idx_t i = 0; i < StepsOf(count); i++) {
      Operation<INPUT_TYPE, STATE, OP>(state, input, unary_input);
    }
  }
};

template<typename OP, typename STRING_OP>
AggregateFunctionSet BitAggregates() {
  AggregateFunctionSet result;
  for (const auto& type : LogicalType::Integral()) {
    result.AddFunction(
      irs::Resolve<IntegralTypes>(type.InternalType(), [&]<typename T> {
        return AggregateFunction::UnaryAggregate<BitStateOf<T>, T, T, OP>(
          type, type, "arg");
      }));
  }
  result.AddFunction(AggregateFunction::UnaryAggregate<BitStringState, string_t,
                                                       string_t, STRING_OP>(
    LogicalType::BIT, LogicalType::BIT, "arg"));
  return result;
}

}  // namespace

AggregateFunctionSet BitAndFun::GetFunctions() {
  return BitAggregates<BitAndOperation, BitStringAndOperation>();
}

AggregateFunctionSet BitOrFun::GetFunctions() {
  return BitAggregates<BitOrOperation, BitStringOrOperation>();
}

AggregateFunctionSet BitXorFun::GetFunctions() {
  return BitAggregates<BitXorOperation, BitStringXorOperation>();
}

}  // namespace duckdb
