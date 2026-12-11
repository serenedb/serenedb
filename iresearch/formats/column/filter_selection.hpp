////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <iresearch/common/types.hpp>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/planner/table_filter_state.hpp>

#include "iresearch/utils/shared.hpp"

namespace irs {

duckdb::idx_t FilterSelection(duckdb::SelectionVector& sel,
                              duckdb::Vector& vector,
                              duckdb::TableFilterState& filter_state,
                              duckdb::idx_t scan_count,
                              duckdb::idx_t& approved_tuple_count);

void ListEveryRow(duckdb::SelectionVector& sel, duckdb::idx_t span);

bool ListsWindowRows(const duckdb::SelectionVector& sel, duckdb::idx_t count,
                     duckdb::idx_t span);

template<typename Keep>
IRS_FORCE_INLINE duckdb::idx_t KeepRows(duckdb::SelectionVector& sel,
                                        duckdb::idx_t count, duckdb::idx_t span,
                                        Keep&& keep) {
  duckdb::idx_t kept = 0;
  if (count != span) {
    for (duckdb::idx_t i = 0; i < count; ++i) {
      const auto row = sel.get_index(i);
      if (keep(row)) {
        sel.set_index(kept++, row);
      }
    }
    return kept;
  }
  duckdb::idx_t row = 0;
  while (row != span && keep(row)) {
    ++row;
  }
  if (row == span) {
    return span;
  }
  ListEveryRow(sel, row);
  kept = row;
  while (++row != span) {
    if (keep(row)) {
      sel.set_index(kept++, row);
    }
  }
  return kept;
}

}  // namespace irs
