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

#include "iresearch/common/sorting/row_pages.hpp"

#include <algorithm>
#include <cstring>
#include <utility>

#include "iresearch/common/types/string_copy.hpp"

namespace irs {

PageWriter::PageWriter(const RowFormat& format, size_t page_bytes,
                       size_t bytes_beside_row)
  : _format{format},
    _row_bytes{format.Width() + bytes_beside_row},
    _page_bytes{std::max(page_bytes, _row_bytes)},
    _copier{format},
    _page(_page_bytes) {}

void PageWriter::Add(std::span<const ordering::WordRow> rows) {
  const auto heap_of = [&](size_t count) {
    return _format.HeapBytes(count, [&](size_t i) { return rows[i].row; });
  };
  const auto fits = [&](size_t count, size_t heap) {
    return (_rows + count) * _row_bytes + _heap_bytes + heap <= _page_bytes;
  };
  while (!rows.empty()) {
    size_t room =
      (_page_bytes - std::min(_page_bytes, _heap_bytes)) / _row_bytes;
    room -= std::min(room, _rows);
    if (room == 0) {
      Flush();
      continue;
    }
    size_t count = std::min<size_t>({room, rows.size(), STANDARD_VECTOR_SIZE});
    size_t heap = heap_of(count);
    while (count > 1 && !fits(count, heap)) {
      count /= 2;
      heap = heap_of(count);
    }
    if (_rows != 0 && !fits(count, heap)) {
      Flush();
      continue;
    }
    if (const size_t needed = _heap_bytes + heap + duckdb::STRING_COPY_SLACK;
        heap != 0 && needed > _heap.size()) {
      _heap.resize(std::max(needed, 2 * _heap.size()));
    }
    _copier.Copy(rows.first(count), _page.data() + _rows * _format.Width(),
                 _heap.data() + _heap_bytes, _heap_bytes);
    _rows += count;
    _heap_bytes += heap;
    rows = rows.subspan(count);
  }
}

void PageWriter::Finish() {
  if (_rows != 0) {
    Flush();
  }
}

void PageWriter::Flush() {
  const size_t row_bytes = _rows * _format.Width();
  const size_t bytes = row_bytes + _heap_bytes;
  RowPage page{.rows = _rows, .first_row = KeepFirstRow()};
  _page.resize(std::max(bytes, _page.size()));
  if (_heap_bytes != 0) {
    std::memcpy(_page.data() + row_bytes, _heap.data(), _heap_bytes);
  }
  Store(std::move(page), std::span{_page}.first(bytes));
  _rows = 0;
  _heap_bytes = 0;
}

std::unique_ptr<duckdb::data_t[]> PageWriter::KeepFirstRow() const {
  const size_t width = _format.Width();
  const size_t heap = _format.HeapBytes(
    1, [&](size_t) { return reinterpret_cast<uintptr_t>(_page.data()); });
  auto kept = std::make_unique_for_overwrite<duckdb::data_t[]>(width + heap);
  std::memcpy(kept.get(), _page.data(), width);
  if (heap != 0) {
    std::memcpy(kept.get() + width, _heap.data(), heap);
    PointHeaps(_format, kept.get(), 1, nullptr, kept.get() + width);
  }
  return kept;
}

}  // namespace irs
