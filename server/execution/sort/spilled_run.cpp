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

#include "server/execution/sort/spilled_run.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <iterator>
#include <ranges>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"

namespace irs {

void SpilledRun::Add(TrackedVector<SpilledPage> more) {
  for (SpilledPage& page : more) {
    page.first = size;
    size += page.rows;
    bytes += page.range.size;
    pages.push_back(std::move(page));
  }
}

void SpilledRun::CutPages(size_t count, TrackedVector<SpilledPage>& cut) {
  for (SpilledPage& page : std::span{pages}.subspan(count)) {
    size -= page.rows;
    bytes -= page.range.size;
    cut.push_back(std::move(page));
  }
  pages.resize(count);
}

std::shared_ptr<duckdb::TemporaryRunFile> RunFiles::FileOf(size_t part,
                                                           size_t parts) {
  SDB_ASSERT(part < parts);
  File& of_part = _files[((part + 1) * _files.size() - 1) / parts];
  const absl::MutexLock lock{&of_part.mutex};
  auto file = of_part.file.lock();
  if (!file) {
    file =
      duckdb::BufferManager::GetBufferManager(_context).CreateTemporaryRunFile(
        duckdb::MemoryTag::ORDER_BY);
    of_part.file = file;
  }
  return file;
}

void RunWriter::Store(RowPage page, std::span<duckdb::data_t> bytes) {
  _pages.push_back(
    {std::move(page), _file,
     _file->Append(_context, bytes.data(), bytes.size(), _compressed)});
}

void PageReader::Read(const SpilledPage& page, duckdb::AllocatedData& memory) {
  if (memory.GetSize() < page.range.size) {
    memory.Reset();
    memory = _allocator.Allocate(page.range.size);
  }
  page.file->Read(_context, page.range, memory.get(), _compressed);
  PointHeaps(_format, memory.get(), page.rows, nullptr,
             memory.get() + page.rows * _format.Width());
}

TrackedVector<HeldPages::Page>::iterator HeldPages::Find(const SpilledRun& run,
                                                         size_t page) {
  return absl::c_find_if(_pages, [&](const Page& each) {
    return each.run == &run && each.number == page;
  });
}

duckdb::AllocatedData HeldPages::Take(const SpilledRun& run, size_t page) {
  const auto held = Find(run, page);
  if (held == _pages.end()) {
    return {};
  }
  auto memory = std::move(held->memory);
  _pages.erase(held);
  return memory;
}

uint64_t HeldPages::Rows(const SpilledRun& run, size_t page) {
  auto held = Find(run, page);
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
                     const SpilledRun& run, size_t page, size_t end,
                     duckdb::AllocatedData first)
  : _reader{context, allocator, format},
    _format{format},
    _run{run},
    _next{page},
    _end{end},
    _first{std::move(first)} {
  if (!_first.IsSet()) {
    HintNext();
  }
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
  _free.append_range(std::views::as_rvalue(_retired));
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
  if (_first.IsSet()) {
    read.memory = std::move(_first);
    return read;
  }
  if (!_free.empty()) {
    read = std::move(_free.back());
    _free.pop_back();
  }
  _reader.Read(page, read.memory);
  return read;
}

}  // namespace irs
