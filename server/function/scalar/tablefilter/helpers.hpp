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

#include "iresearch/types/statistics/propagate_result.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/function/scalar_function.hpp"
#include "server/planner/filter/state.hpp"

namespace duckdb {

struct SelectivityTrackingLocalState : public FunctionLocalState {
  SelectivityTrackingLocalState(idx_t n_vectors_to_check,
                                float selectivity_threshold)
    : stats(n_vectors_to_check, selectivity_threshold) {}

  SelectivityStats stats;
};

template<typename FUNCTION>
void SetPropertiesOfFilter(FUNCTION& function,
                           const std::unique_ptr<Expression>& filter) {
  function.SetErrorMode(filter && filter->CanThrow()
                          ? FunctionErrors::CAN_THROW_RUNTIME_ERROR
                          : FunctionErrors::CANNOT_ERROR);
  if (filter && filter->IsVolatile()) {
    function.SetVolatile();
  }
}

inline idx_t SetAllTrueSelection(idx_t count,
                                 optional_ptr<SelectionVector> true_sel,
                                 optional_ptr<SelectionVector> false_sel) {
  if (true_sel) {
    for (idx_t i = 0; i < count; i++) {
      true_sel->set_index(i, i);
    }
  }
  return count;
}

inline idx_t SetAllTrueSelection(idx_t count,
                                 optional_ptr<const SelectionVector> sel,
                                 optional_ptr<SelectionVector> true_sel,
                                 optional_ptr<SelectionVector> false_sel) {
  if (!sel) {
    return SetAllTrueSelection(count, true_sel, false_sel);
  }
  if (true_sel) {
    for (idx_t i = 0; i < count; i++) {
      true_sel->set_index(i, sel->get_index(i));
    }
  }
  return count;
}

inline idx_t FillSelectionInversion(idx_t count,
                                    const SelectionVector& true_sel,
                                    idx_t true_count,
                                    optional_ptr<SelectionVector> false_sel) {
  if (!false_sel) {
    return count - true_count;
  }
  return SelectionVector::Inverted(true_sel, *false_sel, true_count, count);
}

inline SelectionVector& GetFilterResultSelection(
  idx_t count, optional_ptr<const SelectionVector> input_sel,
  optional_ptr<SelectionVector> true_sel, SelectionVector& scratch_sel) {
  if (true_sel && (!input_sel || true_sel.get() != input_sel.get())) {
    return *true_sel;
  }
  // Preserve the input selection until TranslateSelection has mapped the local
  // matches.
  if (scratch_sel.Capacity() < count) {
    scratch_sel.Initialize(count);
  }
  return scratch_sel;
}

inline idx_t TranslateSelection(idx_t count,
                                optional_ptr<const SelectionVector> input_sel,
                                const SelectionVector& local_true_sel,
                                idx_t local_true_count,
                                optional_ptr<SelectionVector> true_sel,
                                optional_ptr<SelectionVector> false_sel) {
  if (local_true_count == count) {
    return SetAllTrueSelection(count, input_sel, true_sel, false_sel);
  }
  if (!input_sel) {
    if (true_sel && true_sel.get() != &local_true_sel) {
      for (idx_t i = 0; i < local_true_count; i++) {
        true_sel->set_index(i, local_true_sel.get_index(i));
      }
    }
    if (false_sel) {
      FillSelectionInversion(count, local_true_sel, local_true_count,
                             false_sel);
    }
    return local_true_count;
  }
  if (false_sel) {
    idx_t false_count = 0;
    idx_t true_offset = 0;
    for (idx_t i = 0; i < count; i++) {
      // Read both indices before either output can overwrite them.
      auto row = input_sel->get_index(i);
      if (true_offset < local_true_count &&
          local_true_sel.get_index(true_offset) == i) {
        if (true_sel) {
          true_sel->set_index(true_offset, row);
        }
        true_offset++;
      } else {
        false_sel->set_index(false_count++, row);
      }
    }
  } else if (true_sel) {
    for (idx_t i = 0; i < local_true_count; i++) {
      true_sel->set_index(i, input_sel->get_index(local_true_sel.get_index(i)));
    }
  }
  return local_true_count;
}

template<typename FIND>
idx_t SelectFilteredRows(idx_t count,
                         optional_ptr<const SelectionVector> input_sel,
                         optional_ptr<SelectionVector> true_sel,
                         optional_ptr<SelectionVector> false_sel,
                         SelectionVector& scratch_sel, FIND&& find) {
  auto& positions =
    GetFilterResultSelection(count, input_sel, true_sel, scratch_sel);
  const idx_t found = find(positions);
  return TranslateSelection(count, input_sel, positions, found, true_sel,
                            false_sel);
}

template<typename DATA, typename PRUNE>
FilterPropagateResult PruneByColumn(const FunctionStatisticsPruneInput& input,
                                    PRUNE&& prune) {
  const auto* column_stats = input.ChildStats(0);
  if (!input.bind_data || !column_stats) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  return prune(downCast<DATA>(*input.bind_data), *column_stats);
}

void TableFilterFunctionSerialize(Serializer& serializer,
                                  const optional_ptr<FunctionData> bind_data,
                                  const BoundScalarFunction& function);
//! Shared to_string callback for the internal tablefilter scalar functions:
//! renders each via ExpressionFilter::InternalFunctionToString, so a rejected
//! filter in a Filter node reads the same as when it is pushed into a scan
//! (e.g. "optional: Dynamic Filter (col)" instead of the raw function call).
std::string TableFilterFunctionToString(FunctionToStringInput& input);

void OptionalFilterSerialize(Serializer& serializer,
                             const optional_ptr<FunctionData> bind_data,
                             const BoundScalarFunction& function);

ScalarFunction MakeTableFilterFunction(
  const char* name, const LogicalType& input_type, init_local_state_t init,
  scalar_function_select_t select, propagate_filter_t prune,
  function_serialize_t serialize = TableFilterFunctionSerialize);

}  // namespace duckdb
