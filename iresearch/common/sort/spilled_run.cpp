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

#include "iresearch/common/sorting/spilled_run.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cstring>
#include <iterator>
#include <utility>

#include "iresearch/utils/assert.hpp"

namespace irs {

void SpilledRun::Add(std::vector<SpilledPage> more) {
  for (SpilledPage& page : more) {
    page.first = size;
    size += page.rows;
    bytes += page.range.size;
    pages.push_back(std::move(page));
  }
}

void SpilledRun::CutPages(size_t count, std::vector<SpilledPage>& cut) {
  for (SpilledPage& page : std::span{pages}.subspan(count)) {
    size -= page.rows;
    bytes -= page.range.size;
    cut.push_back(std::move(page));
  }
  pages.resize(count);
}

size_t SpilledRun::PageOf(size_t row) const {
  const auto after = absl::c_upper_bound(
    pages, row,
    [](size_t row, const SpilledPage& page) { return row < page.first; });
  return static_cast<size_t>(after - pages.begin()) - 1;
}

void FreePages(std::span<const SpilledPage> pages) {
  for (auto page = pages.begin(); page != pages.end();) {
    const SpilledPage& first = *page;
    const size_t begin = first.range.offset;
    size_t end = begin;
    do {
      end += page->range.stored_size;
      ++page;
    } while (page != pages.end() && page->file == first.file &&
             page->range.offset == end);
    first.file->Free(begin, end - begin);
  }
}

PageWriter::PageWriter(duckdb::ClientContext& context, const RowFormat& format,
                       std::shared_ptr<duckdb::TemporaryRunFile> file,
                       size_t page_bytes)
  : _context{context},
    _format{format},
    _file{std::move(file)},
    _page_bytes{std::max(page_bytes, format.Width())},
    _copier{format},
    _page(_page_bytes) {}

void PageWriter::Add(std::span<const ordering::WordRow> rows) {
  const size_t width = _format.Width();
  const auto heap_of = [&](size_t count) {
    return _format.HeapBytes(count, [&](size_t i) { return rows[i].row; });
  };
  while (!rows.empty()) {
    size_t room = (_page_bytes - std::min(_page_bytes, _heap_bytes)) / width;
    room -= std::min(room, _rows);
    if (room == 0) {
      Flush();
      continue;
    }
    size_t count = std::min<size_t>({room, rows.size(), STANDARD_VECTOR_SIZE});
    size_t heap = heap_of(count);
    while (count > 1 &&
           (_rows + count) * width + _heap_bytes + heap > _page_bytes) {
      count /= 2;
      heap = heap_of(count);
    }
    if (_rows != 0 &&
        (_rows + count) * width + _heap_bytes + heap > _page_bytes) {
      Flush();
      continue;
    }
    if (const size_t needed = _heap_bytes + heap + duckdb::STRING_COPY_SLACK;
        heap != 0 && needed > _heap.size()) {
      _heap.resize(std::max(needed, 2 * _heap.size()));
    }
    _copier.Copy(rows.first(count), _page.data() + _rows * width,
                 _heap.data() + _heap_bytes, _heap_bytes);
    _rows += count;
    _heap_bytes += heap;
    rows = rows.subspan(count);
  }
}

std::vector<SpilledPage> PageWriter::Finish() {
  if (_rows != 0) {
    Flush();
  }
  return std::move(_pages);
}

void PageWriter::Flush() {
  const size_t row_bytes = _rows * _format.Width();
  const size_t bytes = row_bytes + _heap_bytes;
  auto first_row = KeepFirstRow();
  _page.resize(std::max(bytes, _page.size()));
  auto* const page = _page.data();
  if (_heap_bytes != 0) {
    std::memcpy(page + row_bytes, _heap.data(), _heap_bytes);
  }
  _pages.push_back({
    .file = _file,
    .range = _file->Append(_context, page, bytes),
    .rows = _rows,
    .first = 0,
    .first_row = std::move(first_row),
  });
  _rows = 0;
  _heap_bytes = 0;
}

std::unique_ptr<duckdb::data_t[]> PageWriter::KeepFirstRow() {
  const size_t width = _format.Width();
  const size_t heap = _format.HeapBytes(
    1, [&](size_t) { return reinterpret_cast<uintptr_t>(_page.data()); });
  auto kept = std::make_unique_for_overwrite<duckdb::data_t[]>(width + heap);
  std::memcpy(kept.get(), _page.data(), width);
  if (heap != 0) {
    std::memcpy(kept.get() + width, _heap.data(), heap);
    PointHeaps(_format, kept.get(), 1, kept.get() + width);
  }
  return kept;
}

void PageReader::Read(const SpilledPage& page, duckdb::AllocatedData& memory) {
  if (memory.GetSize() < page.range.size) {
    memory.Reset();
    memory = _allocator.Allocate(page.range.size);
  }
  page.file->Read(_context, page.range, memory.get(), _compressed);
  PointHeaps(_format, memory.get(), page.rows,
             memory.get() + page.rows * _format.Width());
}

uint64_t HeldPages::Rows(const SpilledRun& run, size_t page) {
  auto held = absl::c_find_if(_pages, [&](const Page& each) {
    return each.run == &run && each.number == page;
  });
  if (held == _pages.end()) {
    Page read{.run = &run, .number = page, .memory = {}};
    _reader.Read(run.pages[page], read.memory);
    _pages.push_back(std::move(read));
    held = std::prev(_pages.end());
  }
  return reinterpret_cast<uintptr_t>(held->memory.get());
}

RunReader::RunReader(duckdb::ClientContext& context,
                     duckdb::Allocator& allocator, const RowFormat& format,
                     const SpilledRun& run, size_t page, size_t end)
  : _reader{context, allocator, format},
    _format{format},
    _run{run},
    _next{page},
    _end{end} {
  HintNext();
}

void RunReader::HintNext() const {
  if (_next != _end) {
    const SpilledPage& page = _run.pages[_next];
    page.file->HintRead(page.range);
  }
}

RunReader::Rows RunReader::RowsFrom(size_t row) const {
  const auto page =
    absl::c_find_if(_pages, [&](const Page& page) { return row < page.End(); });
  SDB_ASSERT(page != _pages.end());
  const size_t skipped = row - page->begin;
  return {page->rows + skipped * _format.Width(), page->size - skipped};
}

void RunReader::Forget() {
  absl::c_move(_retired, std::back_inserter(_free));
  _retired.clear();
}

RunReader::Page RunReader::ReadPage(size_t kept) {
  const SpilledPage& page = _run.pages[_next++];
  HintNext();
  while (!_pages.empty() && _pages.front().End() <= kept) {
    _retired.push_back(std::move(_pages.front()));
    _pages.erase(_pages.begin());
  }
  Page read;
  if (!_free.empty()) {
    read = std::move(_free.back());
    _free.pop_back();
  }
  _reader.Read(page, read.memory);
  return read;
}

}  // namespace irs
