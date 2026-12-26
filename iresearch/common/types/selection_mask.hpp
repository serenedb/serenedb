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

#include <array>
#include <cstdint>

#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/types/selection_vector.hpp"
#include "iresearch/common/types/validity_mask.hpp"

namespace duckdb {

inline idx_t SplitSelection(const uint64_t* accepted, idx_t count,
                            optional_ptr<const SelectionVector> sel,
                            SelectionVector& true_sel,
                            optional_ptr<SelectionVector> false_sel) {
  if (!false_sel) {
    return true_sel.SelectMask(accepted, count, sel.get());
  }
  std::array<uint64_t, ValidityMask::STANDARD_ENTRY_COUNT> refused;
  for (idx_t word = 0; word * 64 < count; ++word) {
    refused[word] = ~accepted[word];
  }
  if (sel && false_sel->data() == sel->data()) {
    const idx_t selected = true_sel.SelectMask(accepted, count, sel.get());
    false_sel->SelectMask(refused.data(), count, sel.get());
    return selected;
  }
  false_sel->SelectMask(refused.data(), count, sel.get());
  return true_sel.SelectMask(accepted, count, sel.get());
}

}  // namespace duckdb
