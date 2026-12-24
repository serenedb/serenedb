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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/common/sorting/row_format.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/ordering/sort_keys.hpp"

namespace irs {

struct RowPage {
  size_t rows = 0;
  size_t first = 0;
  std::unique_ptr<duckdb::data_t[]> first_row;

  uint64_t FirstRow() const {
    return reinterpret_cast<uintptr_t>(first_row.get());
  }
};

template<typename Page>
size_t PageOf(const std::vector<Page>& pages, size_t row) {
  const auto after = absl::c_upper_bound(
    pages, row,
    [](size_t row, const RowPage& page) { return row < page.first; });
  return static_cast<size_t>(after - pages.begin()) - 1;
}

class PageWriter {
 public:
  PageWriter(const RowFormat& format, size_t page_bytes,
             size_t bytes_beside_row);
  virtual ~PageWriter() = default;

  PageWriter(const PageWriter&) = delete;
  PageWriter& operator=(const PageWriter&) = delete;

  void Add(std::span<const ordering::WordRow> rows);
  void Finish();

 protected:
  virtual void Store(RowPage page, std::span<duckdb::data_t> bytes) = 0;

  const RowFormat& _format;

 private:
  void Flush();
  std::unique_ptr<duckdb::data_t[]> KeepFirstRow() const;

  const size_t _row_bytes;
  const size_t _page_bytes;
  RowCopier _copier;
  std::vector<duckdb::data_t> _page;
  ScratchVector<duckdb::data_t> _heap;
  size_t _rows = 0;
  size_t _heap_bytes = 0;
};

}  // namespace irs
