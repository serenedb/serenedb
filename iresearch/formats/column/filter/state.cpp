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

#include "iresearch/formats/column/filter/state.hpp"

#include "iresearch/formats/column/filter/boolean_cache.hpp"
#include "iresearch/utils/debug/d_assert.hpp"

namespace duckdb {

TableFilterState::~TableFilterState() {
  if (cache_identity) {
    cache_identity->valid = false;
  }
}

std::unique_ptr<TableFilterCache> TableFilterState::CreateCache(Vector& values,
                                                                idx_t count) {
  D_ASSERT(can_cache);
  std::unique_ptr<TableFilterCache> result;
  if (can_cache_result) {
    SelectionVector selected;
    auto selected_count = count;
    executor->FilterSelection(selected, values, count, selected_count);
    result =
      std::make_unique<BooleanFilterCache>(selected, selected_count, count);
  } else {
    result = executor->CreateCache(values, count);
  }
  if (!cache_identity) {
    cache_identity = std::make_shared<TableFilterCacheIdentity>();
  }
  result->BindTo(cache_identity);
  return result;
}

}  // namespace duckdb
