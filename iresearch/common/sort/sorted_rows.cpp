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

#include "iresearch/common/sorting/sorted_rows.hpp"

#include <absl/algorithm/container.h>

#include <array>
#include <iterator>
#include <utility>

#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/utils/assert.hpp"

namespace irs {

SortedRows::SortedRows(duckdb::ClientContext& context, const RowFormat& format,
                       RowSorter& sorter, std::span<const KeyRange> ranges)
  : _context{context},
    _allocator{duckdb::BufferAllocator::Get(context)},
    _format{format},
    _plan{format.PlanFor(ranges)},
    _size{sorter.SortedRows()},
    _merging{_size == 0 ? RowSorter::Merging{}
                        : sorter.StartMerge(0, {})},
    _parts{_merging.merge ? _merging.merge->Parts() : 0},
    _parts_left{_parts},
    _on_disk{_merging.merge &&
             (_merging.merge->HasRuns() ||
              (sorter.CanSpill() &&
               _merging.RoomFor(context, _size * sizeof(Item)) <
                 _size * sizeof(Item)))} {
  if (_on_disk) {
    _pages.resize(_parts);
  } else if (_size != 0) {
    _items = _allocator.Allocate(_size * sizeof(Item));
  }
}

bool SortedRows::Merge() {
  RowMerge::Scan::Buffers buffers;
  std::shared_ptr<duckdb::TemporaryRunFile> file;
  while (true) {
    const size_t part = _next_part.fetch_add(1, std::memory_order_relaxed);
    if (part >= _parts) {
      return false;
    }
    MergePart(part, buffers, file);
    if (_parts_left.fetch_sub(1, std::memory_order_acq_rel) == 1) {
      break;
    }
  }
  if (_on_disk) {
    for (auto& pages : _pages) {
      _run.Add(std::move(pages));
    }
    _merging = {};
  }
  return true;
}

void SortedRows::MergePart(size_t part, RowMerge::Scan::Buffers& buffers,
                           std::shared_ptr<duckdb::TemporaryRunFile>& file) {
  RowMerge::Scan scan{*_merging.merge, part, buffers};
  if (!_on_disk) {
    const auto keys = _plan.SortKeys();
    Item* items = reinterpret_cast<Item*>(_items.get()) + scan.First();
    const Item* const end = reinterpret_cast<Item*>(_items.get()) + _size;
    while (const size_t count = scan.Next(
             {items, std::min<size_t>(end - items, STANDARD_VECTOR_SIZE)})) {
      _context.InterruptCheck();
      keys.Load(items, count, 0);
      items += count;
    }
    return;
  }
  if (!file) {
    file =
      duckdb::BufferManager::GetBufferManager(_context).CreateTemporaryRunFile(
        duckdb::MemoryTag::ORDER_BY);
  }
  PageWriter writer{_context, _format, file, _merging.page_bytes};
  std::array<Item, STANDARD_VECTOR_SIZE> items;
  while (const size_t count = scan.Next(items)) {
    _context.InterruptCheck();
    writer.Add(std::span{items}.first(count));
    scan.Forget();
  }
  _pages[part] = writer.Finish();
}

SortedRows::Item SortedRows::FirstOf(size_t page) const {
  Item item{0, reinterpret_cast<uintptr_t>(_run.pages[page].first_row.get())};
  _plan.SortKeys().Load(&item, 1, 0);
  return item;
}

SortedRows::Reader::Reader(const SortedRows& rows)
  : _rows{rows}, _reader{rows._context, rows._allocator, rows._format} {
  if (!rows._on_disk) {
    _items = reinterpret_cast<const Item*>(rows._items.get());
    _size = rows._size;
  }
}

void SortedRows::Reader::Load(size_t row) {
  SDB_ASSERT(_rows._on_disk && row < _rows._size);
  const size_t number = _rows._run.PageOf(row);
  auto held = absl::c_find_if(
    _held, [&](const Page& page) { return page.number == number; });
  if (held == _held.end()) {
    _held.push_back(Read(number));
    held = std::prev(_held.end());
  }
  const SpilledPage& page = _rows._run.pages[number];
  _items = reinterpret_cast<const Item*>(held->items.get());
  _begin = page.first;
  _size = page.rows;
}

SortedRows::Reader::Page SortedRows::Reader::Read(size_t number) {
  const SpilledPage& from = _rows._run.pages[number];
  Page page;
  if (!_free.empty()) {
    page = std::move(_free.back());
    _free.pop_back();
  }
  page.number = number;
  _reader.Read(from, page.rows);
  if (page.items.GetSize() < from.rows * sizeof(Item)) {
    page.items.Reset();
    page.items = _rows._allocator.Allocate(from.rows * sizeof(Item));
  }
  auto* const items = reinterpret_cast<Item*>(page.items.get());
  const auto first = reinterpret_cast<uintptr_t>(page.rows.get());
  for (size_t i = 0; i < from.rows; ++i) {
    items[i].row = first + i * _rows._format.Width();
  }
  _rows._plan.SortKeys().Load(items, from.rows, 0);
  return page;
}

void SortedRows::Reader::Forget() {
  const auto unused = absl::c_stable_partition(_held, [&](const Page& page) {
    return reinterpret_cast<const Item*>(page.items.get()) == _items;
  });
  std::move(unused, _held.end(), std::back_inserter(_free));
  _held.erase(unused, _held.end());
}

}  // namespace irs
