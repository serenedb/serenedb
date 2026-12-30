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

#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

const SelectionVector* ConstantVector::ZeroSelectionVector() {
  static const SelectionVector ZERO_SELECTION_VECTOR =
    SelectionVector(const_cast<sel_t*>(ConstantVector::ZERO_VECTOR),
                    STANDARD_VECTOR_SIZE);  // NOLINT
  return &ZERO_SELECTION_VECTOR;
}

const SelectionVector* FlatVector::IncrementalSelectionVector() {
  static const SelectionVector INCREMENTAL_SELECTION_VECTOR;
  return &INCREMENTAL_SELECTION_VECTOR;
}

const sel_t ConstantVector::ZERO_VECTOR[STANDARD_VECTOR_SIZE] = {0};

}  // namespace duckdb
