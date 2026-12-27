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
