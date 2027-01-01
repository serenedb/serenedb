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

#pragma once

#include <array>
#include <cmath>
#include <type_traits>
#include <utility>

#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/operator/add.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/function/aggregate_state.hpp"
#include "server/function/aggregate_state_layout.hpp"

namespace duckdb {

inline void KahanAddInternal(double input, double& summed, double& err) {
  const double newval = summed + input;
  const double input_part = newval - summed;
  err += ((newval - input_part) - summed) + (input_part - input);
  summed = newval;
}

inline void KahanAddRun(const double* input, idx_t count, double& summed,
                        double& err) {
  constexpr idx_t LANES = 8;
  if (count >= LANES) {
    std::array<double, LANES> sums{};
    std::array<double, LANES> errs{};
    const auto* end = input + count - count % LANES;
    for (; input != end; input += LANES) {
      for (idx_t lane = 0; lane < LANES; ++lane) {
        KahanAddInternal(input[lane], sums[lane], errs[lane]);
      }
    }
    for (idx_t lane = 0; lane < LANES; ++lane) {
      KahanAddInternal(sums[lane], summed, err);
      err += errs[lane];
    }
    count %= LANES;
  }
  for (idx_t i = 0; i < count; ++i) {
    KahanAddInternal(input[i], summed, err);
  }
}

inline void KahanAddRepeated(double input, double input_err, idx_t count,
                             double& summed, double& err) {
  const auto times = static_cast<double>(count);
  const double product = input * times;
  KahanAddInternal(product, summed, err);
  err += input_err * times - std::fma(input, times, -product);
}

inline double KahanFinalize(double summed, double err) {
  return std::isfinite(summed) ? summed - err : summed;
}

template<typename T>
void CombineSumStateValue(T& target, const T& source) {
  if constexpr (std::is_same_v<T, hugeint_t>) {
    target = Hugeint::Add(target, source);
  } else if constexpr (std::is_same_v<T, uhugeint_t>) {
    target = Uhugeint::Add(target, source);
  } else if constexpr (std::is_same_v<T, interval_t>) {
    target = AddOperator::Operation<interval_t, interval_t, interval_t>(target,
                                                                        source);
  } else {
    target += source;
  }
}

[[noreturn]] IRS_NO_INLINE inline void ThrowRepeatedCombineOverflow() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                  ERR_MSG("Overflow in repeated aggregate state combine"));
}

struct RepeatedStateValue {
  template<typename T>
  static T Multiply(const T& input, idx_t count) {
    SDB_ASSERT(std::in_range<int64_t>(count));
    if constexpr (std::is_floating_point_v<T>) {
      return input * static_cast<T>(count);
    } else if constexpr (std::is_same_v<T, interval_t>) {
      return MultiplyOperator::Operation<interval_t, int64_t, interval_t>(
        input, static_cast<int64_t>(count));
    } else if constexpr (std::is_integral_v<T>) {
      static_assert(sizeof(T) == sizeof(count));
      T result;
      if (!TryMultiplyOperator::Operation(input, static_cast<T>(count),
                                          result)) {
        ThrowRepeatedCombineOverflow();
      }
      return result;
    } else if (count == 1) {
      return input;
    } else if constexpr (std::is_same_v<T, hugeint_t>) {
      return Hugeint::Multiply(input, Hugeint::Convert(count));
    } else {
      static_assert(std::is_same_v<T, uhugeint_t>);
      return Uhugeint::Multiply(input, Uhugeint::Convert(count));
    }
  }

  template<typename T>
  static void Add(T& target, const T& input) {
    if constexpr (std::is_integral_v<T>) {
      if (!TryAddOperator::Operation(target, input, target)) {
        ThrowCombineOverflow();
      }
    } else {
      CombineSumStateValue(target, input);
    }
  }

  template<typename STATE>
  static void AddRepeated(STATE& state,
                          const decltype(std::declval<STATE>().value)& input,
                          idx_t count) {
    Add(state.value, Multiply(input, count));
  }
};

struct BaseCountFunction {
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
    if constexpr (std::is_integral_v<T>) {
      if (!std::in_range<T>(state)) [[unlikely]] {
        ThrowCombineOverflow();
      }
    }
    target = static_cast<T>(state);
  }
};

template<typename T>
struct SumState {
  using value_type = T;
  using STATE_TYPE = OptionalStateType<T>;
  T value;
  bool is_set;
};

struct KahanSumState {
  static constexpr const char* STATE_NAMES[] = {"value", "err"};
  using STATE_TYPE = OptionalStateType<StructStateType<double, double>>;

  double value;
  double err;
  bool is_set;

  void Combine(const KahanSumState& other) {
    this->is_set = other.is_set || this->is_set;
    KahanAddInternal(other.value, this->value, this->err);
    this->err += other.err;
  }
};

struct RegularAdd {
  template<typename STATE, typename T>
  static void AddNumber(STATE& state, T input) {
    state.value += input;
  }

  template<typename STATE, typename T>
  static void AddConstant(STATE& state, T input, idx_t count) {
    RepeatedStateValue::AddRepeated(state, input, count);
  }
};

struct CheckedAdd {
  template<typename STATE, typename T>
  static void AddNumber(STATE& state, T input) {
    CombineSumStateValue(state.value, input);
  }

  template<typename STATE, typename T>
  static void AddConstant(STATE& state, T input, idx_t count) {
    RepeatedStateValue::AddRepeated(state, input, count);
  }
};

struct KahanAdd {
  template<typename STATE, typename T>
  static void AddNumber(STATE& state, T input) {
    KahanAddInternal(input, state.value, state.err);
  }

  template<typename STATE, typename T>
  static void AddConstant(STATE& state, T input, idx_t count) {
    KahanAddInternal(input * count, state.value, state.err);
  }
};

struct AddToHugeint {
  static void AddValue(hugeint_t& result, uint64_t value, int positive) {
    // integer summation taken from Tim Gubner et al. - Efficient Query
    // Processing with Optimistically Compressed Hash Tables & Strings in the
    // USSR

    // add the value to the lower part of the hugeint
    result.lower += value;
    // now handle overflows
    int overflow = result.lower < value;
    result.upper += overflow + positive - 1;
  }

  template<typename STATE, typename T>
  static void AddNumber(STATE& state, T input) {
    AddValue(state.value, uint64_t(input), input >= 0);
  }

  template<typename STATE, typename T>
  static void AddConstant(STATE& state, T input, idx_t count) {
    if constexpr (std::is_same<T, hugeint_t>()) {
      RepeatedStateValue::AddRepeated(state, input, count);
      return;
    } else {
      // add a constant X number of times
      // fast path: check if value * count fits into a uint64_t
      if (input >= 0 &&
          (count == 0 ||
           uint64_t(input) <= (std::numeric_limits<uint64_t>::max() / count))) {
        // if it does just multiply it and add the value
        uint64_t value = uint64_t(input) * count;
        AddValue(state.value, value, 1);
      } else {
        // if it doesn't fit we have two choices
        // either we loop over count and add the values individually
        // or we convert to a hugeint and multiply the hugeint
        // the problem is that hugeint multiplication is expensive
        // hence we switch here: with a low count we do the loop
        // with a high count we do the hugeint multiplication
        if (count < 8) {
          for (idx_t i = 0; i < count; i++) {
            AddValue(state.value, uint64_t(input), input >= 0);
          }
        } else {
          hugeint_t addition = hugeint_t(input) * Hugeint::Convert(count);
          state.value += addition;
        }
      }
    }
  }
};

struct AddSmallToHugeint : public AddToHugeint {
  static void AddValue(hugeint_t& result, uint64_t value, int positive) {
    result.lower += value;
    int overflow = result.lower < value;
    if (!(overflow ^ positive)) {
      result.upper += -1 + 2 * positive;
    }
  }

  template<typename STATE, typename T>
  static void AddNumber(STATE& state, T input) {
    AddValue(state.value, uint64_t(input), input >= 0);
  }
};

template<typename STATEOP, typename ADDOP>
struct BaseSumOperation {
  static constexpr bool PLAIN_STATE = true;

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target,
                      AggregateInputData& aggr_input_data) {
    STATEOP::template Combine<STATE>(source, target, aggr_input_data);
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput&) {
    STATEOP::template AddValues<STATE>(state, 1);
    ADDOP::template AddNumber<STATE, INPUT_TYPE>(state, input);
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput&, idx_t count) {
    STATEOP::template AddValues<STATE>(state, count);
    ADDOP::template AddConstant<STATE, INPUT_TYPE>(state, input, count);
  }
  static bool IgnoreNull() { return true; }
};

template<typename STATEOP>
struct SmallHugeintInputs {
  using SmallInputOperation = BaseSumOperation<STATEOP, AddSmallToHugeint>;

  template<typename INPUT_TYPE>
  static bool SmallInputs(Vector& input, idx_t count) {
    if constexpr (sizeof(INPUT_TYPE) <= sizeof(int32_t)) {
      return true;
    } else {
      constexpr idx_t SAMPLES = 8;
      UnifiedVectorFormat format;
      input.ToUnifiedFormat(format);
      auto data = UnifiedVectorFormat::GetData<INPUT_TYPE>(format);
      uint64_t bits = 0;
      for (idx_t i = 0; i < count; i += count / SAMPLES + 1) {
        const auto idx = format.sel->get_index(i);
        if (format.validity.RowIsValid(idx)) {
          bits |= static_cast<uint64_t>(data[idx]) + (uint64_t(1) << 52);
        }
      }
      return bits < (uint64_t(1) << 53);
    }
  }
};

}  // namespace duckdb
