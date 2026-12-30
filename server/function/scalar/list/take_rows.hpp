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

#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

template<typename RowOf>
void TakeRowsOrNull(Vector& result, const Vector& source, idx_t count,
                    RowOf&& row_of) {
  SelectionVector rows(count);
  irs::TrackedVector<idx_t> nulls;
  optional_idx any_row;
  for (idx_t i = 0; i < count; ++i) {
    const optional_idx row = row_of(i);
    if (!row.IsValid()) {
      nulls.push_back(i);
      continue;
    }
    rows.set_index(i, row.GetIndex());
    any_row = row;
  }
  if (nulls.empty()) {
    result.Slice(source, rows, count);
    return;
  }
  if (any_row.IsValid()) {
    for (const auto i : nulls) {
      rows.set_index(i, any_row.GetIndex());
    }
    VectorOperations::Copy(source, result, rows, count, 0, 0);
  }
  for (const auto i : nulls) {
    FlatVector::SetNull(result, i, true);
  }
}

}  // namespace duckdb
