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

#include <limits>

#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

template<typename RowOf>
void TakeRowsOrNull(Vector& result, const Vector& source, idx_t count,
                    RowOf&& row_of) {
  constexpr auto kMissing = std::numeric_limits<sel_t>::max();
  SelectionVector rows(count);
  idx_t missing = 0;
  for (idx_t i = 0; i < count; ++i) {
    const optional_idx row = row_of(i);
    if (!row.IsValid()) {
      rows.set_index(i, kMissing);
      ++missing;
      continue;
    }
    rows.set_index(i, row.GetIndex());
  }
  if (missing == 0) {
    result.Slice(source, rows, count);
    return;
  }
  if (missing == count) {
    ConstantVector::SetNull(result, count_t(count));
    return;
  }
  ValidityArray found;
  const auto is_found = found.Allocate(count);
  for (idx_t i = 0; i < count; ++i) {
    const auto row = rows.get_index_unsafe(i);
    is_found[i] = row != kMissing;
    rows.set_index(i, is_found[i] ? row : 0);
  }
  ValidityMask valid(count);
  found.Pack(valid, count);
  result.Reference(source);
  result.Flatten(rows, count);
  FlatVector::SetNulls(result, valid, count);
}

}  // namespace duckdb
