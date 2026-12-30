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

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/vector/buffer.hpp"
#include "iresearch/vector/selection.hpp"

namespace duckdb {

//! Selection vector cache used for caching vector slices
struct SelCache {
  irs::containers::FlatHashMap<sel_t*, std::shared_ptr<VectorBuffer>> cache;
};

class MergedSelections {
 public:
  void Restart() { count = 0; }
  const SelectionVector& Merge(const SelectionVector& rows,
                               const SelectionVector& sel, idx_t sel_count);

 private:
  struct Merged {
    const sel_t* from = nullptr;
    SelectionVector rows;
  };

  std::vector<Merged> merged;
  idx_t count = 0;
};

}  // namespace duckdb
