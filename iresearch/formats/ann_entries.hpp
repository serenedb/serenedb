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

#include <absl/algorithm/container.h>

#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/formats/column/read_context.hpp"

namespace irs {

class AnnEntries {
 public:
  AnnEntries(const ColumnReader& list, ReadContext& ctx);

  uint32_t Count() const noexcept { return _list_first.back(); }
  uint32_t First(uint32_t row) const noexcept {
    return _list_first[_row_list[row]];
  }
  uint32_t End(uint32_t row) const noexcept {
    return _list_first[_row_list[row] + 1];
  }
  std::span<const uint32_t> RowsOf(uint32_t entry) const noexcept {
    const auto list = static_cast<size_t>(
      absl::c_upper_bound(_list_first, entry) - _list_first.begin() - 1);
    return std::span<const uint32_t>{_rows}.subspan(
      _rows_first[list], _rows_first[list + 1] - _rows_first[list]);
  }

 private:
  std::vector<uint32_t> _row_list;
  std::vector<uint32_t> _list_first;
  std::vector<uint32_t> _rows_first;
  std::vector<uint32_t> _rows;
};

}  // namespace irs
