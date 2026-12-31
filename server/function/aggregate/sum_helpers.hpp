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
#include <limits>
#include <optional>
#include <type_traits>
#include <utility>

#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/operator/add.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/types/statistics/numeric_sum.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/validity_range.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/aggregate/clustered.hpp"
#include "server/function/aggregate/distributive_function_utils.hpp"
#include "server/function/aggregate_state.hpp"
#include "server/function/aggregate_state_layout.hpp"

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
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
          ERR_MSG("Overflow in repeated aggregate state combine"));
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
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
          ERR_MSG("Overflow in repeated aggregate state combine"));
      }
    } else if constexpr (std::is_same<T, interval_t>()) {
      target = AddOperator::Operation<interval_t, interval_t, interval_t>(
        target, input);
    } else {
      if (!TryAddOperator::Operation(target, input, target)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
          ERR_MSG("Overflow in repeated aggregate state combine"));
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
  const double newval = summed + input;
  const double input_part = newval - summed;
  err += ((newval - input_part) - summed) + (input_part - input);
  summed = newval;
}

static inline void KahanAddRun(const double* input, idx_t count, double& summed,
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

static inline double KahanFinalize(double summed, double err) {
  return std::isfinite(summed) ? summed - err : summed;
}

template<typename T>
static inline void CombineSumStateValue(T& target, const T& source) {
  if constexpr (std::is_same_v<T, hugeint_t>) {
    target = Hugeint::Add(target, source);
  } else if constexpr (std::is_same_v<T, interval_t>) {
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
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                      ERR_MSG("Overflow in repeated aggregate state combine"));
    }
    return repeated_count;
  }

  template<typename COUNT_TYPE>
  static void AddCount(COUNT_TYPE& target_count, COUNT_TYPE repeated_count) {
    if (!TryAddOperator::Operation(target_count, repeated_count,
                                   target_count)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                      ERR_MSG("Overflow in repeated aggregate state combine"));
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
  template<typename STATE, typename OP>
  static void RepeatedCombine(const STATE& source, STATE& target,
                              AggregateInputData& input, idx_t count) {
    STATEOP::RepeatedState::Combine(source, target, input, count);
  }

  template<typename INPUT_TYPE, typename STATE, typename OP, typename ROWS>
  static void ClusteredOp(STATE& state, const INPUT_TYPE* values,
                          AggregateUnaryInput& input, const ROWS& rows) {
    if constexpr (SUMMABLE<INPUT_TYPE> && std::is_integral_v<INPUT_TYPE>) {
      constexpr bool FITS = std::is_same_v<decltype(state.value), int64_t>;
      if (FITS || rows.count >= ClusteredAggr::RUNLENGTH_THRESHOLD) {
        std::conditional_t<FITS, Int64Sum, ValueSum<INPUT_TYPE>> sum;
        STATEOP::AddValues(state, AddRows(sum, values, rows));
        AddSum(state.value, sum.Total());
        return;
      }
    }
    if constexpr (std::is_same_v<INPUT_TYPE, hugeint_t> && ROWS::CONSECUTIVE) {
      if (rows.count >= ClusteredAggr::LONG_RUN) {
        ValueSum<INPUT_TYPE> sum;
        const auto count = AddRows(sum, values, rows);
        if (const auto total = sum.Total()) {
          STATEOP::AddValues(state, count);
          AddSum(state.value, *total);
          return;
        }
      }
    }
    ClusteredStateCopy::ClusteredOp<INPUT_TYPE, STATE, OP>(state, values, input,
                                                           rows);
  }

  template<typename INPUT_TYPE, typename STATE>
    requires(std::is_same_v<ADDOP, AddToHugeint> &&
             std::is_integral_v<INPUT_TYPE>)
  static void ClusteredDictionaryOp(const UnifiedVectorFormat& format,
                                    const ClusteredAggr& clustered,
                                    const int64_t* values) {
    const auto* const entries = format.sel->data();
    const auto& validity = format.validity;
    clustered.VisitRuns([&](data_ptr_t state_ptr, const auto& rows) {
      auto& state = *reinterpret_cast<STATE*>(state_ptr);
      int64_t sum = 0;
      idx_t count = rows.count;
      if (STATEOP::COUNTS_VALUES && validity.CanHaveNull()) {
        count = 0;
        for (idx_t i = 0; i < rows.count; i++) {
          const auto entry = entries[rows[i]];
          sum += values[entry];
          count += validity.RowIsValidUnsafe(entry);
        }
      } else {
        for (idx_t i = 0; i < rows.count; i++) {
          sum += values[entries[rows[i]]];
        }
      }
      if constexpr (!STATEOP::COUNTS_VALUES) {
        if (sum == 0 && !state.is_set && validity.CanHaveNull()) {
          count = 0;
          for (idx_t i = 0; i < rows.count && count == 0; i++) {
            count = validity.RowIsValidUnsafe(entries[rows[i]]);
          }
        }
      }
      STATEOP::AddValues(state, count);
      state.value = Hugeint::Add(state.value, sum);
    });
  }

 private:
  template<typename SUM, typename T, typename ROWS>
  IRS_FORCE_INLINE static idx_t AddRows(SUM& sum, const T* values,
                                        const ROWS& rows) {
    if constexpr (ROWS::CONSECUTIVE) {
      if (rows.count >= ClusteredAggr::LONG_RUN) {
        sum =
          AddUpValues<SUM>(values, *rows.validity, rows[0], rows[rows.count]);
        return rows.CountValid();
      }
    }
    idx_t count = 0;
    rows.VisitValid(0, [&](idx_t row) {
      sum.Add(values[row]);
      ++count;
    });
    return count;
  }

  static void AddSum(hugeint_t& value, const hugeint_t& sum) {
    value = Hugeint::Add(value, sum);
  }

  static void AddSum(int64_t& value, int64_t sum) { value += sum; }
};

template<typename STATEOP>
struct ClusteredKahanOperation : public BaseSumOperation<STATEOP, KahanAdd>,
                                 public ClusteredStateCopy {
  template<typename INPUT_TYPE, typename STATE, typename OP, typename ROWS>
  static void ClusteredOp(STATE& state, const INPUT_TYPE* values,
                          AggregateUnaryInput& input, const ROWS& rows) {
    if constexpr (ROWS::CONSECUTIVE) {
      if (rows.count >= ClusteredAggr::LONG_RUN &&
          rows.CountValid() == rows.count) {
        STATEOP::AddValues(state, rows.count);
        KahanAddRun(values + rows[0], rows.count, state.value, state.err);
        return;
      }
    }
    ClusteredStateCopy::ClusteredOp<INPUT_TYPE, STATE, OP>(state, values, input,
                                                           rows);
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
