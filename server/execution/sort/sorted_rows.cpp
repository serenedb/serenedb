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

#include "server/execution/sort/sorted_rows.hpp"

#include <atomic>
#include <cstring>
#include <utility>

#include "iresearch/io/buffer/block_handle.hpp"
#include "iresearch/io/buffer/block_size.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace irs {

class SortedRows::Block {
 public:
  static constexpr size_t kBytesBesideRow = sizeof(Item);

  static size_t RoomFor(size_t block_bytes) {
    return block_bytes - sizeof(uint64_t);
  }
  static size_t BytesFor(size_t rows, size_t row_bytes) {
    return sizeof(uint64_t) + rows * sizeof(Item) + row_bytes;
  }

  Block(const SortedRows& sorted, size_t rows, duckdb::data_ptr_t bytes)
    : _format{sorted._format},
      _plan{sorted._plan},
      _rows{rows},
      _bytes{bytes} {}

  Item* Items() const {
    return reinterpret_cast<Item*>(_bytes + sizeof(uint64_t));
  }
  duckdb::data_ptr_t Rows() const {
    return reinterpret_cast<duckdb::data_ptr_t>(Items() + _rows);
  }

  void Place() const {
    PointHeaps(_format, Rows(), _rows, nullptr, Heap());
    Item* const items = Items();
    const auto first = reinterpret_cast<uintptr_t>(Rows());
    for (size_t i = 0; i < _rows; ++i) {
      items[i].row = first + i * _format.Width();
    }
    _plan.SortKeys().Load(items, _rows, 0);
    PlacedAt().store(Address(), std::memory_order_release);
  }

  bool IsMoved() const {
    return PlacedAt().load(std::memory_order_acquire) != Address();
  }

  void Move() const {
    const uint64_t moved =
      Address() - PlacedAt().load(std::memory_order_relaxed);
    for (Item& item : std::span{Items(), _rows}) {
      item.row += moved;
    }
    const auto heap = reinterpret_cast<uintptr_t>(Heap());
    PointHeaps(_format, Rows(), _rows, RowAt(heap - moved), RowAt(heap));
    PlacedAt().store(Address(), std::memory_order_release);
  }

 private:
  duckdb::data_ptr_t Heap() const { return Rows() + _rows * _format.Width(); }
  uint64_t Address() const { return reinterpret_cast<uintptr_t>(_bytes); }
  std::atomic_ref<uint64_t> PlacedAt() const {
    return std::atomic_ref{*reinterpret_cast<uint64_t*>(_bytes)};
  }

  const RowFormat& _format;
  const Plan& _plan;
  const size_t _rows;
  const duckdb::data_ptr_t _bytes;
};

class SortedRows::Writer final : public PageWriter {
 public:
  Writer(SortedRows& sorted, std::shared_ptr<duckdb::TemporaryRunFile>& file)
    : PageWriter{
        sorted._format,
        Block::RoomFor(BlockBytes(sorted._merging.page_bytes - kHeader)),
        Block::kBytesBesideRow},
      _sorted{sorted},
      _file{file} {}

  TrackedVector<Page> TakePages() {
    _sorted._context.counters.bytes_spilled += _stored;
    return std::move(_pages);
  }

 private:
  static constexpr auto kTag = duckdb::MemoryTag::ORDER_BY;
  static constexpr size_t kHeader = duckdb::Storage::DEFAULT_BLOCK_HEADER_SIZE;

  static size_t BlockBytes(size_t bytes) {
    return duckdb::AlignValue<size_t,
                              duckdb::TEMPORARY_BUFFER_SIZE_GRANULARITY>(
             bytes + kHeader) -
           kHeader;
  }

  void Store(RowPage page, std::span<duckdb::data_t> bytes) final {
    const size_t used = Block::BytesFor(page.rows, bytes.size());
    if (const size_t size = BlockBytes(used);
        _sorted.TakeRoom(size) ||
        _sorted._buffers.RoomOnDisk() < bytes.size()) {
      auto held =
        _sorted._buffers.Allocate(_sorted._context, kTag, size, false);
      const Block block{_sorted, page.rows, held.GetDataMutable()};
      std::memcpy(block.Rows(), bytes.data(), bytes.size());
      block.Place();
      held.GetMemory().SetUsedSize(used);
      _pages.push_back({{std::move(page), nullptr, {}}, held.GetBlockHandle()});
      return;
    }
    if (!_file) {
      _file = _sorted._buffers.CreateTemporaryRunFile(kTag);
    }
    const auto range =
      _file->Append(_sorted._context, bytes.data(), bytes.size(), _compressed);
    _stored += range.stored_size;
    _pages.push_back({{std::move(page), _file, range},
                      _sorted._buffers.RegisterUnloadedMemory(
                        kTag, used, duckdb::DestroyBufferUpon::EVICTION)});
  }

  SortedRows& _sorted;
  std::shared_ptr<duckdb::TemporaryRunFile>& _file;
  duckdb::AllocatedData _compressed;
  TrackedVector<Page> _pages;
  size_t _stored = 0;
};

SortedRows::SortedRows(duckdb::ClientContext& context, const RowFormat& format,
                       RowSorter& sorter, std::span<const KeyRange> ranges)
  : _context{context},
    _buffers{duckdb::BufferManager::GetBufferManager(context)},
    _format{format},
    _plan{format.PlanFor(ranges)},
    _size{sorter.SortedRows()},
    _merging{_size == 0 ? RowSorter::Merging{} : sorter.StartMerge(0, {})},
    _parts{_merging.merge ? _merging.merge->Parts() : 0},
    _tasks{std::max<size_t>(std::min(_parts, _merging.threads), 1)},
    _parts_left{_parts},
    _in_pages{
      _merging.merge &&
      (_merging.merge->HasRuns() || sorter.TakesMoreThan(kShareInPlace) ||
       (sorter.CanSpill() && _merging.RoomFor(context, _size * sizeof(Item)) <
                               _size * sizeof(Item)))} {
  if (_in_pages) {
    constexpr size_t kUnusedShare = 8;
    const size_t used =
      Block::BytesFor(_size, _size * (_merging.row_bytes + 1));
    const size_t bytes = used + used / kUnusedShare +
                         _parts * duckdb::TEMPORARY_BUFFER_SIZE_GRANULARITY;
    _room = _merging.RoomFor(context, bytes);
    const size_t memory = _merging.memory->GetReservation();
    _most_held = bytes <= memory ? memory : memory / 2;
    _part_pages.resize(_parts);
  } else if (_size != 0) {
    _items = context.memory->sort_allocator.Allocate(_size * sizeof(Item));
  }
}

bool SortedRows::Merge() {
  if (_workers.fetch_add(1, std::memory_order_relaxed) >= _tasks) {
    return false;
  }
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
  if (_in_pages) {
    JoinPages();
  }
  return true;
}

void SortedRows::MergePart(size_t part, RowMerge::Scan::Buffers& buffers,
                           std::shared_ptr<duckdb::TemporaryRunFile>& file) {
  RowMerge::Scan scan{*_merging.merge, part, buffers};
  if (_in_pages) {
    Writer writer{*this, file};
    scan.WritePages(writer);
    scan.Finish();
    _part_pages[part] = writer.TakePages();
    return;
  }
  const auto keys = _plan.SortKeys();
  Item* items = reinterpret_cast<Item*>(_items.get()) + scan.First();
  const Item* const end = reinterpret_cast<Item*>(_items.get()) + _size;
  while (const size_t count = scan.Next(
           {items, std::min<size_t>(end - items, STANDARD_VECTOR_SIZE)})) {
    _context.InterruptCheck();
    keys.Load(items, count, 0);
    items += count;
  }
}

void SortedRows::JoinPages() {
  size_t first = 0;
  for (auto& pages : std::exchange(_part_pages, {})) {
    for (Page& page : pages) {
      page.first = std::exchange(first, first + page.rows);
      _pages.push_back(std::move(page));
    }
  }
  _page_locks = MakeTrackedArray<absl::Mutex>(_pages.size(),
                                              _context.memory->sort_allocator);
  _merging = {};
}

bool SortedRows::TakeRoom(size_t bytes) {
  const size_t most =
    std::min(_most_held, _room + _merging.merge->FreedBytes());
  if (_held_bytes.fetch_add(bytes, std::memory_order_relaxed) + bytes <= most) {
    return true;
  }
  _held_bytes.fetch_sub(bytes, std::memory_order_relaxed);
  return false;
}

duckdb::BufferHandle SortedRows::Pin(size_t number,
                                     duckdb::AllocatedData& compressed) {
  Page& page = _pages[number];
  const auto block_of = [&](duckdb::data_ptr_t bytes) {
    return Block{*this, page.rows, bytes};
  };
  auto held = _buffers.Pin(_context, page.block);
  if (held.IsValid() && !block_of(held.GetDataMutable()).IsMoved()) {
    return held;
  }
  const absl::MutexLock lock{&_page_locks[number]};
  if (!held.IsValid()) {
    held = _buffers.Pin(_context, page.block);
  }
  if (!held.IsValid()) {
    auto& memory = page.block->GetMemory();
    auto load =
      _buffers.PrepareLoad(memory, Block::BytesFor(page.rows, page.range.size));
    const Block block = block_of(load.buffer->GetDataMutable());
    page.file->Read(_context, page.range, block.Rows(), compressed);
    block.Place();
    return _buffers.CompleteLoad(memory, std::move(load));
  }
  if (const Block block = block_of(held.GetDataMutable()); block.IsMoved()) {
    block.Move();
  }
  return held;
}

SortedRows::Reader::Reader(SortedRows& rows) : _rows{rows} {
  if (!rows._in_pages) {
    _items = reinterpret_cast<const Item*>(rows._items.get());
    _size = rows._size;
  }
}

void SortedRows::Reader::Load(size_t row) {
  SDB_ASSERT(_rows._in_pages && row < _rows._size);
  _page = PageOf(_rows._pages, row);
  auto& held = _held[_page];
  if (!held.IsValid()) {
    held = _rows.Pin(_page, _compressed);
  }
  const Page& page = _rows._pages[_page];
  _items = Block{_rows, page.rows, held.GetDataMutable()}.Items();
  _begin = page.first;
  _size = page.rows;
}

void SortedRows::Reader::Forget() {
  if (_held.size() > 1) {
    absl::erase_if(_held,
                   [&](const auto& held) { return held.first != _page; });
  }
}

}  // namespace irs
