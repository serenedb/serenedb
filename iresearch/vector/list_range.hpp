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

#include "iresearch/vector/list.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

struct ListChildRange {
  idx_t offset = 0;
  idx_t length = 0;
  bool contiguous = true;

  void Add(list_entry_t entry) {
    if (!entry.length) {
      return;
    }
    if (!length) {
      offset = entry.offset;
    }
    contiguous &= entry.offset == offset + length;
    length += entry.length;
  }

  SelectionVector Select(const Vector& lists, idx_t first, idx_t count) const {
    SelectionVector sel;
    if (!contiguous) {
      sel.Initialize(length);
      ListVector::GetConsecutiveChildSelVector(lists, sel, first, count);
    }
    return sel;
  }

  auto Apply(auto& child, const SelectionVector& sel, auto&& use) const {
    if (contiguous && length == child.size()) {
      return use(child);
    }
    auto slice = contiguous ? Vector{child, offset, offset + length}
                            : Vector{child, sel, length};
    return use(slice);
  }
};

}  // namespace duckdb
