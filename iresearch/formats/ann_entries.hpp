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
#include <memory>
#include <span>
#include <vector>

#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace irs {

class AnnEntries {
 public:
  AnnEntries(const ColumnReader& list, ReadContext& ctx);

  const ColumnReader& Vectors() const noexcept { return *_vectors; }
  uint32_t Count() const noexcept {
    return static_cast<uint32_t>(_vectors->RowCount());
  }
  uint32_t First(uint32_t row) const noexcept { return _ranges[row].first; }
  uint32_t End(uint32_t row) const noexcept { return _ranges[row].end; }
  std::span<const doc_id_t> InvalidRows() const noexcept { return _invalid; }
  bool Invalid(doc_id_t row) const noexcept {
    return !_invalid.empty() && absl::c_binary_search(_invalid, row);
  }
  std::span<const uint32_t> RowsOf(uint32_t entry) const noexcept {
    const auto list = static_cast<size_t>(
      absl::c_upper_bound(_list_first, entry) - _list_first.begin() - 1);
    return std::span<const uint32_t>{_rows}.subspan(
      _rows_first[list], _rows_first[list + 1] - _rows_first[list]);
  }

 private:
  struct Range {
    uint32_t first;
    uint32_t end;
  };

  void ReadHot(const ColumnReader& list, ReadContext& ctx);
  void ReadStored(const ColumnReader& list, ReadContext& ctx);

  const ColumnReader* _vectors = nullptr;
  std::unique_ptr<ColumnReader> _hot;
  std::vector<Range> _ranges;
  TrackedVector<doc_id_t> _invalid;
  TrackedVector<uint32_t> _list_first;
  TrackedVector<uint32_t> _rows_first;
  TrackedVector<uint32_t> _rows;
};

}  // namespace irs
