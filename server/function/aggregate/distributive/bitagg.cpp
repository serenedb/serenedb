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
#include "iresearch/utils/string/fixed_string.hpp"
#include "server/function/aggregate/arena_value.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/aggregate/distributive_function_utils.hpp"
#include "server/function/aggregate/executor.hpp"
#include "server/function/aggregate/operators.hpp"

namespace duckdb {
namespace {

template<typename T>
using BitStateOf =
  ReduceState<std::conditional_t<sizeof(T) == sizeof(hugeint_t), T,
                                 typename MakeUnsigned<T>::type>>;

struct BitAndOperation : public ReduceAggregate<BitAnd> {};
struct BitOrOperation : public ReduceAggregate<BitOr> {};

struct BitXorOperation : public ReduceAggregate<BitXor> {
  template<typename T>
  static T InsteadOfNull(T) {
    return T(0);
  }

  template<typename STATE, typename INPUT_TYPE>
  static void ReduceRepeated(STATE& state, const INPUT_TYPE& input,
                             idx_t count) {
    if (count % 2 != 0) {
      Reduce(state, input);
    } else if (count != 0 && !state.is_set) {
      state.value = decltype(state.value)(0);
      state.is_set = true;
    }
  }
};

struct BitStringState {
  using STATE_TYPE = ReduceState<string_t>::STATE_TYPE;

  string_t value;
  bool is_set;
  ArenaString buffer;
};

template<typename OPERATION, irs::utils::detail::FixedString VERB>
struct BitStringOperation {
  template<typename STATE>
  static void Add(STATE& state, const string_t& bits,
                  ArenaAllocator& allocator) {
    if (!state.is_set) {
      state.value = state.buffer.Keep(allocator, bits);
      state.is_set = true;
    } else {
      Bit::Bitwise<OPERATION, VERB>(bits, state.value, state.value);
    }
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput& unary_input, idx_t count) {
    OP::template Operation<INPUT_TYPE, STATE, OP>(state, input, unary_input);
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput& unary_input) {
    Add(state, input, unary_input.input.allocator);
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target,
                      AggregateInputData& aggr_input_data) {
    if (!source.is_set) {
      return;
    }
    auto& allocator = aggr_input_data.allocator;
    if (!target.buffer.Holds(target.value)) {
      target.value = target.buffer.Keep(allocator, target.value);
    }
    Add(target, source.value, allocator);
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

  static bool IgnoreNull() { return true; }
};

using BitStringAndOperation = BitStringOperation<std::bit_and<>, "AND">;
using BitStringOrOperation = BitStringOperation<std::bit_or<>, "OR">;

struct BitStringXorOperation
  : public BitStringOperation<std::bit_xor<>, "XOR"> {
  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput& unary_input, idx_t count) {
    const idx_t steps = count == 0 ? 0 : 2 - count % 2;
    for (idx_t i = 0; i < steps; i++) {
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

AggregateFunctionSet IgnoreRepeats(AggregateFunctionSet functions) {
  functions.ApplyToFunctions([](AggregateFunction& function) {
    function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
    function.SetDistinctDependent(
      AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT);
  });
  return functions;
}

}  // namespace

AggregateFunctionSet BitAndFun::GetFunctions() {
  return IgnoreRepeats(BitAggregates<BitAndOperation, BitStringAndOperation>());
}

AggregateFunctionSet BitOrFun::GetFunctions() {
  return IgnoreRepeats(BitAggregates<BitOrOperation, BitStringOrOperation>());
}

AggregateFunctionSet BitXorFun::GetFunctions() {
  return BitAggregates<BitXorOperation, BitStringXorOperation>();
}

}  // namespace duckdb
