////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <algorithm>
#include <limits>
#include <type_traits>
#include <utility>

#include "iresearch/common/clustered_aggregate.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/operator/add.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/operator/multiply.hpp"
#include "iresearch/common/types/hugeint.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/common/vector/unified_vector_format.hpp"
#include "iresearch/function/aggregate/distributive_function_utils.hpp"
#include "iresearch/function/aggregate_state.hpp"
#include "iresearch/function/aggregate_state_layout.hpp"

namespace duckdb {

struct RepeatedStateValue {
  template<typename T>
  static T Multiply(const T& input, idx_t count) {
    if constexpr (std::is_same<T, double>()) {
      return input * static_cast<double>(count);
    } else if constexpr (std::is_same<T, float>()) {
      return input * static_cast<float>(count);
    } else if constexpr (std::is_same<T, hugeint_t>()) {
      return Hugeint::Multiply(input, Hugeint::Convert(count));
    } else if constexpr (std::is_same<T, interval_t>()) {
      const auto count64 = Cast::Operation<idx_t, int64_t>(count);
      return MultiplyOperator::Operation<interval_t, int64_t, interval_t>(
        input, count64);
    } else {
      T result;
      const auto count_value = Cast::Operation<idx_t, T>(count);
      if (!TryMultiplyOperator::Operation(input, count_value, result)) {
        throw OutOfRangeException(
          "Overflow in repeated aggregate state combine");
      }
      return result;
    }
  }

  template<typename T>
  static void Add(T& target, const T& input) {
    if constexpr (std::is_same<T, double>() || std::is_same<T, float>()) {
      target += input;
    } else if constexpr (std::is_same<T, hugeint_t>()) {
      if (!Hugeint::TryAddInPlace(target, input)) {
        throw OutOfRangeException(
          "Overflow in repeated aggregate state combine");
      }
    } else if constexpr (std::is_same<T, interval_t>()) {
      target = AddOperator::Operation<interval_t, interval_t, interval_t>(
        target, input);
    } else {
      if (!TryAddOperator::Operation(target, input, target)) {
        throw OutOfRangeException(
          "Overflow in repeated aggregate state combine");
      }
    }
  }

  template<typename STATE>
  static void AddRepeated(STATE& state,
                          const decltype(std::declval<STATE>().value)& input,
                          idx_t count) {
    Add(state.value, Multiply(input, count));
  }
};

static inline void KahanAddInternal(double input, double& summed, double& err) {
  double diff = input - err;
  double newval = summed + diff;
  err = (newval - summed) - diff;
  summed = newval;
}

template<typename T>
static inline void CombineSumStateValue(T& target, const T& source) {
  if constexpr (std::is_same<T, hugeint_t>::value) {
    target = Hugeint::Add(target, source);
  } else if constexpr (std::is_same<T, interval_t>::value) {
    target = AddOperator::Operation<interval_t, interval_t, interval_t>(target,
                                                                        source);
  } else {
    target += source;
  }
}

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
    KahanAddInternal(other.err, this->value, this->err);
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

struct HugeintAdd {
  template<typename STATE, typename T>
  static void AddNumber(STATE& state, T input) {
    state.value = Hugeint::Add(state.value, input);
  }

  template<typename STATE, typename T>
  static void AddConstant(STATE& state, T input, idx_t count) {
    RepeatedStateValue::AddRepeated(state, input, count);
  }
};

struct IntervalAdd {
  template<typename STATE, typename T>
  static void AddNumber(STATE& state, T input) {
    state.value = AddOperator::Operation<interval_t, interval_t, interval_t>(
      state.value, input);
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
    }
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

struct RepeatedSumState {
  template<typename STATE>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&,
                      idx_t count) {
    if (!source.is_set) {
      return;
    }
    target.is_set = true;
    RepeatedStateValue::AddRepeated(target, source.value, count);
  }
};

struct RepeatedAverageState {
  template<typename COUNT_TYPE>
  static COUNT_TYPE MultiplyCount(COUNT_TYPE source_count, idx_t count) {
    COUNT_TYPE repeated_count;
    const auto count_value = Cast::Operation<idx_t, COUNT_TYPE>(count);
    if (!TryMultiplyOperator::Operation(source_count, count_value,
                                        repeated_count)) {
      throw OutOfRangeException("Overflow in repeated aggregate state combine");
    }
    return repeated_count;
  }

  template<typename COUNT_TYPE>
  static void AddCount(COUNT_TYPE& target_count, COUNT_TYPE repeated_count) {
    if (!TryAddOperator::Operation(target_count, repeated_count,
                                   target_count)) {
      throw OutOfRangeException("Overflow in repeated aggregate state combine");
    }
  }

  template<typename STATE>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&,
                      idx_t count) {
    if (source.count == 0) {
      return;
    }
    AddCount(target.count, MultiplyCount(source.count, count));
    RepeatedStateValue::AddRepeated(target, source.value, count);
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

template<typename STATEOP, typename ADDOP>
struct ClusteredSumOperation : public BaseSumOperation<STATEOP, ADDOP>,
                               public ClusteredStateCopy {
  static constexpr bool ClusteredI64HugeintSum =
    std::is_same_v<ADDOP, AddToHugeint>;

  template<typename STATE, typename OP>
  static void RepeatedCombine(const STATE& source, STATE& target,
                              AggregateInputData& input, idx_t count) {
    STATEOP::RepeatedState::Combine(source, target, input, count);
  }

  template<typename INPUT_TYPE, typename STATE>
  static void UpdateClusteredLocal(STATE& local, const INPUT_TYPE& input) {
    STATEOP::AddValues(local, 1);
    ADDOP::template AddNumber<STATE, INPUT_TYPE>(local, input);
  }

  template<typename INPUT_TYPE, typename STATE>
  static void UpdateClusteredLocal(STATE& local, const INPUT_TYPE& input,
                                   idx_t count) {
    STATEOP::AddValues(local, count);
    ADDOP::template AddConstant<STATE, INPUT_TYPE>(local, input, count);
  }

  template<typename INPUT_TYPE, typename STATE>
  static void UpdateClusteredLocalRun(STATE& local, const INPUT_TYPE* input,
                                      idx_t count) {
    STATEOP::AddValues(local, count);
    if constexpr (std::is_same_v<ADDOP, RegularAdd> &&
                  std::is_integral_v<INPUT_TYPE> &&
                  sizeof(INPUT_TYPE) <= sizeof(int16_t)) {
      constexpr idx_t BLOCK = 32768;
      for (idx_t start = 0; start < count; start += BLOCK) {
        const auto end = std::min<idx_t>(count, start + BLOCK);
        int32_t partial = 0;
        for (idx_t i = start; i < end; i++) {
          partial += input[i];
        }
        ADDOP::template AddNumber<STATE, int32_t>(local, partial);
      }
    } else if constexpr (ClusteredI64HugeintSum &&
                         std::is_integral_v<INPUT_TYPE>) {
      HugeintHalves halves;
      for (idx_t i = 0; i < count; i++) {
        halves.Add(static_cast<int64_t>(input[i]));
      }
      local.value = Hugeint::Add(local.value, halves.Total());
    } else {
      for (idx_t i = 0; i < count; i++) {
        ADDOP::template AddNumber<STATE, INPUT_TYPE>(local, input[i]);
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
      STATEOP::AddValues(state, run_count);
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
      idx_t values = run_count;
      if (validity.CanHaveNull() && (STATEOP::COUNTS_VALUES || local64 == 0)) {
        values = 0;
        for (idx_t k = 0; k < run_count; k++) {
          values +=
            validity.RowIsValidUnsafe(dict_sel[run_sel ? run_sel[k] : k]);
        }
      }
      STATEOP::AddValues(state, values);
      state.value = Hugeint::Add(state.value, local64);
    }
  }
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
