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

#include "iresearch/utils/compiler.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/function/aggregate_function.hpp"

namespace duckdb {

// Paged access
template<typename INPUT_TYPE>
class WindowColumnCursor {
 public:
  explicit WindowColumnCursor(const WindowPartitionInput& partition)
    : inputs(*partition.inputs) {
    // the quantile parameter is folded into the bind data by the bind, but
    // stays part of the expression tree - only the leading input column is
    // paged in
    D_ASSERT(!partition.column_ids.empty());
    std::vector<column_t> input_ids{partition.column_ids[0]};
    inputs.InitializeScan(scan, input_ids);
    inputs.InitializeScanChunk(scan, page);
  }

  IRS_FORCE_INLINE const INPUT_TYPE& operator[](idx_t row_idx) {
    const auto offset = Seek(row_idx);
    return data[offset];
  }

  IRS_FORCE_INLINE bool RowIsValid(idx_t row_idx) {
    const auto offset = Seek(row_idx);
    return validity->RowIsValid(offset);
  }

 private:
  IRS_FORCE_INLINE idx_t Seek(idx_t row_idx) {
    if (!scan.Contains(row_idx)) [[unlikely]] {
      LoadPage(row_idx);
    }
    D_ASSERT(scan.Contains(row_idx));
    return row_idx - scan.current_row_index;
  }

  IRS_NO_INLINE void LoadPage(idx_t row_idx) {
    inputs.Seek(row_idx, scan, page);
    data = FlatVector::GetData<INPUT_TYPE>(page.data[0]);
    validity = &FlatVector::ValidityMutable(page.data[0]);
  }

  //! Windowed paging
  const ColumnDataCollection& inputs;
  //! The state used for reading the collection on this thread
  ColumnDataScanState scan;
  //! The data chunk paged into into
  DataChunk page;
  //! The data pointer
  const INPUT_TYPE* data = nullptr;
  //! The validity mask
  const ValidityMask* validity = nullptr;
};

template<typename INPUT_TYPE>
struct WindowIncludedRows {
  const ValidityMask& filter_mask;
  WindowColumnCursor<INPUT_TYPE>& cursor;

  IRS_FORCE_INLINE bool operator()(idx_t row_idx) const {
    return filter_mask.RowIsValid(row_idx) && cursor.RowIsValid(row_idx);
  }
};

}  // namespace duckdb
