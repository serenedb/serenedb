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

#include "iresearch/types/operator/add.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "server/execution/aggregate/clustered.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/aggregate/distributive_function_utils.hpp"
#include "server/planner/expression/aggregate.hpp"

namespace duckdb {
namespace {

struct BaseCountFunction {
  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&) {
    target += source;
  }

  template<typename STATE, typename OP>
  static void RepeatedCombine(const STATE& source, STATE& target,
                              AggregateInputData&, idx_t count) {
    STATE repeated_count;
    if (!TryMultiplyOperator::Operation(source, static_cast<STATE>(count),
                                        repeated_count)) {
      throw OutOfRangeException("Overflow in repeated aggregate state combine");
    }
    if (!TryAddOperator::Operation(target, repeated_count, target)) {
      throw OutOfRangeException("Overflow in repeated aggregate state combine");
    }
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    target = state;
  }
};

struct CountStarFunction : public BaseCountFunction {
  template<typename STATE, typename OP>
  static void Operation(STATE& state, AggregateInputData&, idx_t idx) {
    state += 1;
  }

  template<typename STATE, typename OP>
  static void ConstantOperation(STATE& state, AggregateInputData&,
                                idx_t count) {
    state += count;
  }
};

struct CountFunction : public BaseCountFunction {
  using STATE = int64_t;

  static void Operation(STATE& state) { state += 1; }

  static void ConstantOperation(STATE& state, idx_t count) {
    state += UnsafeNumericCast<STATE>(count);
  }

  static bool IgnoreNull() { return true; }

  static inline void CountFlatLoop(STATE** IRS_RESTRICT states,
                                   const ValidityMask& mask, idx_t count) {
    if (mask.CanHaveNull()) {
      idx_t base_idx = 0;
      auto entry_count = ValidityMask::EntryCount(count);
      for (idx_t entry_idx = 0; entry_idx < entry_count; entry_idx++) {
        auto validity_entry = mask.GetValidityEntry(entry_idx);
        idx_t next =
          std::min<idx_t>(base_idx + ValidityMask::BITS_PER_VALUE, count);
        if (ValidityMask::AllValid(validity_entry)) {
          // all valid: perform operation
          for (; base_idx < next; base_idx++) {
            CountFunction::Operation(*states[base_idx]);
          }
        } else if (ValidityMask::NoneValid(validity_entry)) {
          // nothing valid: skip all
          base_idx = next;
          continue;
        } else {
          // partially valid: need to check individual elements for validity
          idx_t start = base_idx;
          for (; base_idx < next; base_idx++) {
            if (ValidityMask::RowIsValid(validity_entry, base_idx - start)) {
              CountFunction::Operation(*states[base_idx]);
            }
          }
        }
      }
    } else {
      for (idx_t i = 0; i < count; i++) {
        CountFunction::Operation(*states[i]);
      }
    }
  }
  using STATE_PTR = STATE* const*;

  static inline void CountScatterLoop(STATE_PTR IRS_RESTRICT states,
                                      const SelectionVector& isel,
                                      const SelectionVector& ssel,
                                      ValidityMask& mask, idx_t count) {
    if (mask.CanHaveNull()) {
      // potential NULL values
      for (idx_t i = 0; i < count; i++) {
        auto idx = isel.get_index(i);
        auto sidx = ssel.get_index(i);
        if (mask.RowIsValid(idx)) {
          CountFunction::Operation(*states[sidx]);
        }
      }
    } else {
      // quick path: no NULL values
      for (idx_t i = 0; i < count; i++) {
        auto sidx = ssel.get_index(i);
        CountFunction::Operation(*states[sidx]);
      }
    }
  }

  static idx_t CountRows(const ValidityMask& validity,
                         const ClusteredAggr::RowRange& rows) {
    return CountValid(validity, rows.begin, rows.begin + rows.count);
  }

  static idx_t CountRows(const ValidityMask& validity,
                         const ClusteredAggr::RowList& rows) {
    if (validity.CannotHaveNull()) {
      return rows.count;
    }
    idx_t count = 0;
    for (idx_t i = 0; i < rows.count; i++) {
      count += validity.RowIsValidUnsafe(rows[i]);
    }
    return count;
  }

  static void CountClusterUpdate(Vector inputs[], AggregateInputData&,
                                 idx_t input_count,
                                 const ClusteredAggr& clustered, idx_t) {
    D_ASSERT(input_count == 1);
    if (inputs[0].GetVectorType() == VectorType::CONSTANT_VECTOR) {
      if (ConstantVector::IsNull(inputs[0])) {
        return;
      }
      for (auto& run : clustered.runs()) {
        auto& state = *reinterpret_cast<STATE*>(run.state);
        state += UnsafeNumericCast<STATE>(run.count);
      }
      return;
    }
    UnifiedVectorFormat format;
    inputs[0].ToUnifiedFormat(format);
    clustered.VisitRuns(format, [&](data_ptr_t state, const auto& rows) {
      *reinterpret_cast<STATE*>(state) +=
        UnsafeNumericCast<STATE>(CountRows(format.validity, rows));
    });
  }

  static void CountScatter(Vector inputs[], AggregateInputData&,
                           idx_t input_count, Vector& states, idx_t count) {
    auto& input = inputs[0];
    if (input.GetVectorType() == VectorType::FLAT_VECTOR &&
        states.GetVectorType() == VectorType::FLAT_VECTOR) {
      auto sdata = FlatVector::GetDataMutable<STATE*>(states);
      CountFlatLoop(sdata, FlatVector::ValidityMutable(input), count);
    } else {
      UnifiedVectorFormat idata, sdata;
      input.ToUnifiedFormat(idata);
      states.ToUnifiedFormat(sdata);
      CountScatterLoop(UnifiedVectorFormat::GetData<STATE*>(sdata), *idata.sel,
                       *sdata.sel, idata.validity, count);
    }
  }

  static inline void CountFlatUpdateLoop(STATE& result,
                                         const ValidityMask& mask,
                                         idx_t count) {
    idx_t base_idx = 0;
    auto entry_count = ValidityMask::EntryCount(count);
    for (idx_t entry_idx = 0; entry_idx < entry_count; entry_idx++) {
      auto validity_entry = mask.GetValidityEntry(entry_idx);
      idx_t next =
        std::min<idx_t>(base_idx + ValidityMask::BITS_PER_VALUE, count);
      if (ValidityMask::AllValid(validity_entry)) {
        // all valid
        result += UnsafeNumericCast<STATE>(next - base_idx);
        base_idx = next;
      } else if (ValidityMask::NoneValid(validity_entry)) {
        // nothing valid: skip all
        base_idx = next;
        continue;
      } else {
        // partially valid: need to check individual elements for validity
        idx_t start = base_idx;
        for (; base_idx < next; base_idx++) {
          if (ValidityMask::RowIsValid(validity_entry, base_idx - start)) {
            result++;
          }
        }
      }
    }
  }
};

AggregateStateLayout GetCountStateType(AggregateLayoutInput& input) {
  auto& function = input.function;
  AggregateStateInput state_input(function, input.bind_data.get());
  return AggregateStateLayout(
    LogicalType::BIGINT,
    AlignValue(function.GetStateSizeCallback()(state_input)));
}

std::unique_ptr<BaseStatistics> CountPropagateStats(
  ClientContext& context, BoundAggregateExpression& expr,
  AggregateStatisticsInput& input) {
  if (!expr.IsDistinct() && !input.child_stats[0].CanHaveNull()) {
    // count on a column without null values: use count star
    expr.FunctionMutable() =
      BoundAggregateFunction(CountStarFun::GetFunction());
    expr.GetChildrenMutable().clear();
  }
  return nullptr;
}

}  // namespace

AggregateFunction CountFunctionBase::GetFunction() {
  AggregateFunction fun(
    {}, LogicalType::BIGINT, AggregateFunction::StateSize<int64_t>,
    AggregateFunction::StateInitialize<int64_t, CountFunction>,
    CountFunction::CountScatter,
    AggregateFunction::StateCombine<int64_t, CountFunction>,
    AggregateFunction::StateFinalize<int64_t, int64_t, CountFunction>,
    FunctionNullHandling::SPECIAL_HANDLING, CountFunction::CountClusterUpdate);
  fun.SetPlainStateValue<int64_t>();
  fun.GetSignature().AddParameter("arg", LogicalTypeId::ANY);
  fun.SetName("count");
  fun.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
  fun.SetStructStateExport(GetCountStateType);
  fun.SetStatisticsCallback(CountPropagateStats);
  return fun;
}

AggregateFunction CountStarFun::GetFunction() {
  auto fun =
    AggregateFunction::NullaryAggregate<int64_t, int64_t, CountStarFunction>(
      LogicalType::BIGINT);
  fun.SetPlainStateValue<int64_t>();
  fun.SetName("count_star");
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  fun.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
  return fun;
}

AggregateFunctionSet CountFun::GetFunctions() {
  AggregateFunction count_function = CountFunctionBase::GetFunction();
  AggregateFunctionSet count("count");
  count.AddFunction(count_function);
  // the count function can also be called without arguments
  count.AddFunction(CountStarFun::GetFunction());
  return count;
}

}  // namespace duckdb
