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

#include <absl/strings/str_cat.h>

#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/planner/filter/table_filter_functions.hpp"
#include "iresearch/planner/table_filter_state.hpp"

namespace duckdb {

struct SelectivityTrackingLocalState : public FunctionLocalState {
  SelectivityTrackingLocalState(idx_t n_vectors_to_check,
                                float selectivity_threshold)
    : stats(n_vectors_to_check, selectivity_threshold) {}

  void Update(idx_t accepted, idx_t processed) {
    stats.Update(accepted, processed);
  }

  bool IsActive() const { return stats.IsActive(); }

  SelectivityOptionalFilterState::SelectivityStats stats;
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

void TableFilterFunctionSerialize(Serializer& serializer,
                                  const optional_ptr<FunctionData> bind_data,
                                  const BoundScalarFunction& function);
//! Shared to_string callback for the internal tablefilter scalar functions:
//! renders each via ExpressionFilter::InternalFunctionToString, so a rejected
//! filter in a Filter node reads the same as when it is pushed into a scan
//! (e.g. "optional: Dynamic Filter (col)" instead of the raw function call).
std::string TableFilterFunctionToString(FunctionToStringInput& input);

inline std::string FormatOptionalFilterString(
  std::string_view child_filter_string) {
  if (child_filter_string.empty()) {
    return "optional";
  }
  return absl::StrCat("optional: ", child_filter_string);
}

}  // namespace duckdb
