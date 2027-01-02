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

#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/vector/selection.hpp"

namespace duckdb {

class DataChunk;
class Vector;

struct ArgumentSelection {
  explicit ArgumentSelection(idx_t count) : column_offsets(count) {}

  std::vector<idx_t> column_offsets;
  SelectionVector gather_sel{STANDARD_VECTOR_SIZE};
  idx_t winners[STANDARD_VECTOR_SIZE];
};

void GatherArguments(DataChunk& args, ArgumentSelection& chosen,
                     Vector& result);

}  // namespace duckdb
