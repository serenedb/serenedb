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

#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/sorting/key_columns.hpp"
#include "iresearch/common/sorting/row_format.hpp"
#include "iresearch/common/sorting/row_merge.hpp"
#include "iresearch/common/sorting/row_pages.hpp"
#include "iresearch/common/sorting/row_sorter.hpp"
#include "iresearch/common/sorting/spilled_run.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/storage/buffer/buffer_handle.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/storage/temporary_file_manager.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/lower_bound.hpp"
#include "iresearch/utils/ordering/sort_keys.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

class SortedRows {
 public:
  using Plan = RowFormat::Plan;
  using Item = ordering::WordRow;

  static constexpr size_t kShareInPlace = 64;

  SortedRows(duckdb::ClientContext& context, const RowFormat& format,
             RowSorter& sorter, std::span<const KeyRange> ranges);

  SortedRows(const SortedRows&) = delete;
  SortedRows& operator=(const SortedRows&) = delete;

  bool Merge();

  size_t Size() const { return _size; }
  size_t Tasks() const { return _tasks; }
  const RowFormat& Format() const { return _format; }
  Plan::Rows KeyRows() const { return Plan::Rows{_plan}; }

  class Reader;

 private:
  struct Page : SpilledPage {
    std::shared_ptr<duckdb::BlockHandle> block;
  };

  class Block;
  class Writer;

  void MergePart(size_t part, RowMerge::Scan::Buffers& buffers,
                 std::shared_ptr<duckdb::TemporaryRunFile>& file);
  void JoinPages();
  template<typename Before>
  size_t PageAfter(size_t page, size_t end, Before before) const {
    const auto keys = _plan.SortKeys();
    if (!before(keys.ItemOf(_pages[page].first_row.Least()))) {
      return page;
    }
    return PartitionIndex(page + 1, end, [&](size_t page) {
      return before(keys.ItemOf(_pages[page].first_row.Most()));
    });
  }
  bool TakeRoom(size_t bytes);
  duckdb::BufferHandle Pin(size_t number, duckdb::AllocatedData& compressed);

  duckdb::ClientContext& _context;
  duckdb::BufferManager& _buffers;
  const RowFormat& _format;
  const Plan _plan;
  const size_t _size;
  RowSorter::Merging _merging;
  const size_t _parts;
  const size_t _tasks;
  std::atomic<size_t> _workers{0};
  std::atomic<size_t> _next_part{0};
  std::atomic<size_t> _parts_left;
  const bool _in_pages;
  duckdb::AllocatedData _items;

  size_t _room = 0;
  size_t _most_held = 0;
  std::atomic<size_t> _held_bytes{0};
  TrackedVector<TrackedVector<Page>> _part_pages;
  TrackedVector<Page> _pages;
  std::unique_ptr<absl::Mutex[]> _page_locks;
};

class SortedRows::Reader {
 public:
  explicit Reader(SortedRows& rows);

  Reader(const Reader&) = delete;
  Reader& operator=(const Reader&) = delete;

  const Item& At(size_t row) {
    if (row - _begin >= _size) [[unlikely]] {
      Load(row);
    }
    return _items[row - _begin];
  }

  duckdb::data_ptr_t Row(size_t row) { return RowAt(At(row).row); }

  void Locate(size_t row, size_t count, duckdb::data_ptr_t* to) {
    for (size_t i = 0; i < count; ++i) {
      to[i] = Row(row + i);
    }
  }

  template<typename Before>
  size_t RowsBefore(size_t from, size_t end, Before before) {
    if (from == end) {
      return from;
    }
    At(from);
    size_t known = std::min(_begin + _size, end);
    const auto& pages = _rows._pages;
    while (known != end && before(_items[known - 1 - _begin])) {
      const size_t next = PageOf(pages, known);
      const size_t after =
        _rows.PageAfter(next, PageOf(pages, end - 1) + 1, before);
      if (after == next) {
        return known;
      }
      from = pages[after - 1].first;
      At(from);
      known = std::min(_begin + _size, end);
    }
    return GallopIndex(
      from, known, [&](size_t row) { return before(_items[row - _begin]); });
  }

  bool HoldsMany() const {
    constexpr size_t kMany = 32;
    return _held.size() >= kMany;
  }
  void Forget();

 private:
  void Load(size_t row);

  SortedRows& _rows;
  const Item* _items = nullptr;
  size_t _begin = 0;
  size_t _size = 0;
  size_t _page = 0;
  TrackedFlatHashMap<size_t, duckdb::BufferHandle> _held;
  duckdb::AllocatedData _compressed;
};

}  // namespace irs
