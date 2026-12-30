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

struct AddCountsFunction : public BaseCountFunction, public ClusteredStateCopy {
  template<typename INPUT_TYPE>
  static AggregateFunction GetFunction(const LogicalType& type) {
    auto fun = AggregateFunction::UnaryAggregate<int64_t, INPUT_TYPE, int64_t,
                                                 AddCountsFunction>(
      type, LogicalType::BIGINT);
    fun.SetStateUpdateCallback(Scatter<INPUT_TYPE>);
    return fun;
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& count,
                        AggregateUnaryInput&) {
    state += count;
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& count,
                                AggregateUnaryInput&, idx_t rows) {
    state += count * UnsafeNumericCast<STATE>(rows);
  }

  template<typename INPUT_TYPE, typename STATE>
  static void UpdateClusteredLocal(STATE& local, const INPUT_TYPE& count,
                                   idx_t rows = 1) {
    local += count * UnsafeNumericCast<STATE>(rows);
  }

  static bool IgnoreNull() { return true; }

  template<typename INPUT_TYPE>
  static void Scatter(Vector inputs[], AggregateInputData& data, idx_t,
                      Vector& states, idx_t count) {
    const auto& counts = inputs[0];
    if (data.clustered ||
        counts.GetVectorType() != VectorType::CONSTANT_VECTOR ||
        states.GetVectorType() != VectorType::FLAT_VECTOR) {
      AggregateExecutor::UnaryScatter<int64_t, INPUT_TYPE, AddCountsFunction>(
        inputs[0], states, data, count);
      return;
    }
    D_ASSERT(!ConstantVector::IsNull(counts));
    const int64_t rows = *ConstantVector::GetData<INPUT_TYPE>(counts);
    auto* const* totals = FlatVector::GetData<int64_t*>(states);
    for (idx_t i = 0; i != count; ++i) {
      *totals[i] += rows;
    }
  }
};

struct CountFunction : public BaseCountFunction {
  using STATE = int64_t;

  static void Operation(STATE& state) { state += 1; }

  static void ConstantOperation(STATE& state, idx_t count) {
    state += UnsafeNumericCast<STATE>(count);
  }

  static bool IgnoreNull() { return true; }

  static inline void CountFlatLoop(STATE** __restrict states,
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

  static inline void CountScatterLoop(STATE_PTR __restrict states,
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

  template<typename INDEXER>
  static void CountClusteredRuns(const ClusteredAggr& cs,
                                 const ValidityMask& validity,
                                 INDEXER indexer) {
    const bool all_valid = !validity.CanHaveNull();
    idx_t pos = 0;
    for (auto& run : cs.runs()) {
      auto& state = *reinterpret_cast<STATE*>(run.state);
      const auto* run_sel = run.sel;
      const auto run_count = run.count;
      if (all_valid) {
        state += UnsafeNumericCast<STATE>(run_count);
      } else {
        for (idx_t k = 0; k < run_count; k++) {
          state += validity.RowIsValidUnsafe(indexer(run_sel, pos, k));
        }
      }
      pos += run_count;
    }
  }

  static void CountScatterClusteredGeneric(Vector& input,
                                           const ClusteredAggr& cs,
                                           idx_t count) {
    if (input.GetVectorType() == VectorType::FLAT_VECTOR) {
      auto& validity = FlatVector::Validity(input);
      CountClusteredRuns(cs, validity,
                         [&](const sel_t* run_sel, idx_t, idx_t k) {
                           return run_sel ? run_sel[k] : k;
                         });
      return;
    }
    UnifiedVectorFormat idata;
    input.ToUnifiedFormat(idata);
    CountClusteredRuns(cs, idata.validity,
                       [&](const sel_t* run_sel, idx_t, idx_t k) {
                         return idata.sel->get_index(run_sel ? run_sel[k] : k);
                       });
  }

  template<bool SIMPLE_DICT>
  static void CountClusteredDict(Vector& input, const ClusteredAggr& clustered,
                                 idx_t count,
                                 const sel_t* cluster_iter = nullptr) {
    UnifiedVectorFormat idata;
    input.ToUnifiedFormat(idata);
    if constexpr (SIMPLE_DICT) {
      CountClusteredRuns(clustered, idata.validity,
                         [&](const sel_t*, idx_t pos, idx_t k) {
                           return cluster_iter[pos + k];
                         });
    } else {
      CountClusteredRuns(
        clustered, idata.validity, [&](const sel_t* run_sel, idx_t, idx_t k) {
          return idata.sel->get_index(run_sel ? run_sel[k] : k);
        });
    }
  }

  static void CountClusterUpdate(Vector inputs[], AggregateInputData&,
                                 idx_t input_count,
                                 const ClusteredAggr& clustered, idx_t count) {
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
    auto* cluster_iter = clustered.ClusterIter(inputs[0]);
    if (cluster_iter) {
      CountClusteredDict<true>(inputs[0], clustered, count, cluster_iter);
      return;
    }
    CountScatterClusteredGeneric(inputs[0], clustered, count);
  }

  static void CountScatter(Vector inputs[], AggregateInputData& aggr_input_data,
                           idx_t input_count, Vector& states, idx_t count) {
    // COUNT(col) clustered fast path: add run counts when the input is
    // all-valid, otherwise count validity bits over each run. For simple DICT
    // input, ClusterIter pre-composes the dict sel once for the whole chunk.
    if (aggr_input_data.clustered) {
      auto& cs = *aggr_input_data.clustered;
      auto* cluster_iter = cs.ClusterIter(inputs[0]);
      if (cluster_iter) {
        CountClusteredDict<true>(inputs[0], cs, count, cluster_iter);
        return;
      }
      CountScatterClusteredGeneric(inputs[0], cs, count);
      return;
    }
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
  fun.SetNeverFails();
  fun.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
  fun.SetStructStateExport(GetCountStateType);
  fun.SetStatisticsCallback(CountPropagateStats);
  return fun;
}

std::unique_ptr<Expression> CountFunctionBase::AddCounts(
  std::unique_ptr<Expression> counts) {
  const auto type = counts->GetReturnType();
  D_ASSERT(type == LogicalType::INTEGER || type == LogicalType::BIGINT);
  auto fun = type == LogicalType::INTEGER
               ? AddCountsFunction::GetFunction<int32_t>(type)
               : AddCountsFunction::GetFunction<int64_t>(type);
  fun.SetName(CountStarFun::Name);
  fun.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
  std::vector<std::unique_ptr<Expression>> children;
  children.push_back(std::move(counts));
  return std::make_unique<BoundAggregateExpression>(
    BoundAggregateFunction(std::move(fun)), std::move(children), nullptr,
    nullptr, AggregateType::NON_DISTINCT);
}

AggregateFunction CountStarFun::GetFunction() {
  auto fun =
    AggregateFunction::NullaryAggregate<int64_t, int64_t, CountStarFunction>(
      LogicalType::BIGINT);
  fun.SetPlainStateValue<int64_t>();
  fun.SetName("count_star");
  fun.SetNeverFails();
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
