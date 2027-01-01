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

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/validity_mask.hpp"

namespace duckdb {

class VectorRows {
 public:
  explicit VectorRows(const UnifiedVectorFormat& data)
    : VectorRows(*data.sel, data.validity) {}
  VectorRows(const SelectionVector& sel, const ValidityMask& validity)
    : sel(sel.data()), validity(validity.GetData()) {}
  bool AllInPlace() const { return !sel && !validity; }
  idx_t Index(idx_t row) const { return sel ? sel[row] : row; }
  bool Valid(idx_t idx) const {
    return !validity || ValidityMask::RowIsValid(
                          validity[idx / ValidityMask::BITS_PER_VALUE],
                          idx % ValidityMask::BITS_PER_VALUE);
  }
  template<typename T>
  const T* Find(const T* values, idx_t row) const {
    const auto idx = Index(row);
    return Valid(idx) ? &values[idx] : nullptr;
  }

 private:
  const sel_t* sel;
  const validity_t* validity;
};

struct ListEntries {
  const list_entry_t* entries = nullptr;
  idx_t array_size = 0;

  list_entry_t operator[](idx_t idx) const {
    return entries ? entries[idx] : list_entry_t(idx * array_size, array_size);
  }
};

}  // namespace duckdb
