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

// This file contains the implementation of the different copy
// functions

#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"

namespace duckdb {

void VectorOperations::Copy(const Vector& source_p, Vector& target,
                            const SelectionVector& sel_p, idx_t source_count,
                            idx_t source_offset, idx_t target_offset) {
  D_ASSERT(source_offset <= source_count);
  target.Copy(source_p, sel_p, source_offset, target_offset,
              source_count - source_offset);
}

void VectorOperations::Copy(const Vector& source, Vector& target,
                            idx_t source_count, idx_t source_offset,
                            idx_t target_offset) {
  VectorOperations::Copy(source, target,
                         *FlatVector::IncrementalSelectionVector(),
                         source_count, source_offset, target_offset);
}

}  // namespace duckdb
