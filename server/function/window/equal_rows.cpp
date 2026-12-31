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

#include "server/function/window/equal_rows.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <bit>
#include <utility>

#include "iresearch/utils/containers/free_memory.hpp"
#include "iresearch/utils/hash/scatter.hpp"
#include "iresearch/utils/sort/ordered_words.hpp"
#include "server/function/window/boundaries_state.hpp"
#include "server/function/window/collection.hpp"
#include "server/planner/expression/reference.hpp"

namespace duckdb {

class WindowEqualRows::Sort final : public WindowIndexSort {
 public:
  Sort(ClientContext& client, std::span<const LogicalType> types,
       std::span<const column_t> columns, WindowEqualRows& equal_rows)
    : WindowIndexSort(client, Orders(types), {columns.begin(), columns.end()},
                      equal_rows._count, true),
      _equal_rows(equal_rows) {}

 private:
  static std::vector<BoundOrderByNode> Orders(
    std::span<const LogicalType> types) {
    std::vector<BoundOrderByNode> orders;
    orders.reserve(types.size());
    for (const auto& type : types) {
      orders.emplace_back(
        OrderType::ASCENDING, OrderByNullType::NULLS_FIRST,
        std::make_unique<BoundReferenceExpression>(type, orders.size()));
    }
    return orders;
  }

  void Allocate(idx_t) final {}

  void BuildBlocks(const Blocks& blocks) final {
    ResolveIndex([&]<typename E> {
      WindowDeltaScanner(
        *sorted, blocks.begin, blocks.end, columns, order_idx.size(),
        [&](const idx_t, DataChunk& prev, DataChunk& curr,
            const idx_t different, SelectionVector&,
            const SelectionVector& matching) {
          const auto before = prev.data.back().Values<E>();
          const auto rows = curr.data.back().Values<E>();
          const auto equal =
            std::min<idx_t>(prev.size(), curr.size()) - different;
          for (idx_t i = 0; i < equal; ++i) {
            const auto at = matching.get_index(i);
            _equal_rows.Link(before[at].GetValueUnsafe(),
                             rows[at].GetValueUnsafe());
          }
        });
    });
  }

  WindowEqualRows& _equal_rows;
};

WindowEqualRows::Local::Local(ExecutionContext& context,
                              const WindowEqualRows& equal_rows) {
  _selected.Initialize(STANDARD_VECTOR_SIZE);
  if (equal_rows._sort) {
    _sort.emplace(context, *equal_rows._sort);
  }
}

void WindowEqualRows::Local::Sink(ExecutionContext& context,
                                  WindowEqualRows& equal_rows, DataChunk& chunk,
                                  const idx_t row_idx,
                                  const WindowCountedRows& counted,
                                  InterruptState& interrupt) {
  const auto count = chunk.size();
  const auto previous = equal_rows._previous.data() + row_idx;
  std::fill_n(previous, count, 0);
  counted.VisitSkipped(
    [&](const idx_t row) { previous[row] = row_idx + row + 1; });
  if (!equal_rows._next.empty()) {
    const auto next = equal_rows._next.data() + row_idx;
    std::fill_n(next, count, DConstants::INVALID_INDEX);
    counted.VisitSkipped([&](const idx_t row) { next[row] = 0; });
  }

  if (_sort) {
    const auto selected = counted.Select(_selected);
    _sort->Sink(context, chunk, row_idx,
                selected == count ? nullptr : &_selected, selected, interrupt);
    return;
  }

  if (!_run) {
    _run = equal_rows.AddRun(row_idx);
  }
  const auto& values = chunk.data[equal_rows._first_column];
  auto with_value = counted;
  with_value.KeepValid(values);
  with_value.VisitSkipped([&](const idx_t row) {
    if (counted.Counts(row)) {
      equal_rows.Append(_run->nulls, {row_idx + row, row_idx + row});
    }
  });
  std::array<uint64_t, STANDARD_VECTOR_SIZE> keys;
  irs::OrderedWords(values, count, keys.data());
  const auto selected = with_value.Select(_selected);
  equal_rows.AddToRun(*_run, keys.data(), {_selected.data(), selected}, row_idx,
                      count);
}

WindowEqualRows::WindowEqualRows(
  ClientContext& client, std::span<const LogicalType> types,
  std::span<const column_t> columns, const idx_t count,
  const optional_ptr<const ValidityMask> partition_mask, const bool links_next)
  : _count(count),
    _first_column(columns[0]),
    _partition_mask(partition_mask),
    _previous(count, Allocator::Get(client)),
    _next(links_next ? count : 0, Allocator::Get(client)),
    _parts(std::bit_ceil(std::clamp<idx_t>(count / MOST_KEYS, 1, MOST_PARTS))) {
  if (types.size() != 1 || irs::OrderedWordsOf(types[0].InternalType()) != 1) {
    _sort = std::make_unique<Sort>(client, types, columns, *this);
  }
}

void WindowEqualRows::Finalize(ExecutionContext& context,
                               InterruptState& interrupt) {
  if (_sort) {
    _sort->Finalize(context, interrupt);
  } else {
    LinkByKey();
  }
}

void WindowEqualRows::KeepFirst(
  const std::span<bool> rows,
  const absl::FunctionRef<void(idx_t begin, idx_t end)> kept) {
  static constexpr idx_t UNIT_ROWS = 1 << 14;
  idx_t seen = 0;
  idx_t partition = 0;
  _steps.RunRows(
    KEEP_FIRST, _count, UNIT_ROWS, [&](const idx_t begin, const idx_t end) {
      idx_t missing = 1;
      const auto start = WindowBoundariesState::FindPrevStart(
        *_partition_mask, seen, begin + 1, missing);
      if (missing == 0) {
        partition = start;
      }
      const auto previous = _previous.data();
      WindowBoundariesState::VisitPartitions(
        *_partition_mask, begin, end, [&](idx_t row, const idx_t next) {
          const auto first = row == begin ? partition : row;
          for (; row < next; ++row) {
            rows[row] = previous[row] <= first;
          }
          partition = first;
        });
      seen = end;
      kept(begin, end);
    });
  _steps.Help(FREE, 1, [&](idx_t) { irs::containers::FreeMemory(_previous); });
}

WindowEqualRows::Run& WindowEqualRows::AddRun(const idx_t begin) {
  auto run = std::make_unique<Run>();
  run->begin = begin;
  run->linked_from = begin;
  run->continues_partition =
    _partition_mask && !_partition_mask->RowIsValid(begin);
  absl::MutexLock guard(_lock);
  return *_runs.emplace_back(std::move(run));
}

void WindowEqualRows::Append(KeyRowsMap& linked, const uint64_t key,
                             const LinkedRows rows) {
  const auto [it, inserted] = linked.try_emplace(key, rows);
  if (!inserted) {
    Append(it->second, rows);
  }
}

void WindowEqualRows::AddToPart(Run& run, const uint64_t key,
                                const LinkedRows rows) const {
  auto& added = run.parts[irs::RandomPlace(key, _parts)].emplace_back();
  added.key = key;
  added.rows.first = rows.first;
  added.rows.last = rows.last;
}

void WindowEqualRows::Split(Run& run) const {
  run.parts.resize(_parts);
  for (const auto& [key, rows] : run.linked) {
    AddToPart(run, key, rows);
  }
}

void WindowEqualRows::AddToRun(Run& run, const uint64_t* keys,
                               const std::span<const sel_t> selected,
                               const idx_t row_idx, const idx_t count) {
  const auto add = [&](std::span<const sel_t> rows) {
    if (run.values_differ) {
      for (const auto row : rows) {
        AddToPart(run, keys[row], {row_idx + row, row_idx + row});
      }
    } else {
      for (const auto row : rows) {
        Append(run.linked, keys[row], {row_idx + row, row_idx + row});
      }
    }
  };

  idx_t added = 0;
  if (_partition_mask && (run.values_differ || run.linked.size() > FEW_KEYS)) {
    idx_t missing = 1;
    const auto start = WindowBoundariesState::FindNextStart(
      *_partition_mask, row_idx, row_idx + count, missing);
    if (missing == 0) {
      added = absl::c_lower_bound(selected, start - row_idx) - selected.begin();
      add(selected.first(added));
      if (std::exchange(run.continues_partition, false)) {
        Split(run);
      }
      Clear(run.linked);
      run.linked_from = start;
      run.values_differ =
        run.values_differ &&
        !WindowBoundariesState::HasStart(*_partition_mask, start + 1,
                                         std::min(start + MOST_KEYS, _count));
    }
  }
  add(selected.subspan(added));

  if (run.linked.size() > MOST_KEYS) {
    run.values_differ =
      row_idx + count - run.linked_from < 2 * run.linked.size();
    run.continues_partition = true;
    Split(run);
    Clear(run.linked);
  }
}

void WindowEqualRows::LinkByKey() {
  _steps.Run(ORDER_RUNS, 1, [&](idx_t) {
    absl::c_sort(_runs, [](const auto& lhs, const auto& rhs) {
      return lhs->begin < rhs->begin;
    });
    std::optional<LinkedRows> nulls;
    for (const auto& run : _runs) {
      if (run->nulls) {
        Append(nulls, *run->nulls);
      }
    }
    if (absl::c_any_of(_runs,
                       [](const auto& run) { return !run->parts.empty(); })) {
      return;
    }
    _is_linked = _runs.size() == 1;
    idx_t keys = 0;
    for (const auto& run : _runs) {
      keys += run->linked.size();
    }
    _parts =
      std::bit_ceil(std::min<idx_t>(keys / STANDARD_VECTOR_SIZE, _runs.size()));
  });
  if (_is_linked) {
    return;
  }
  _steps.Run(SPLIT_RUNS, _runs.size(), [&](const idx_t run) {
    Split(*_runs[run]);
    irs::containers::FreeMemory(_runs[run]->linked);
  });
  _steps.Run(LINK_PARTS, _parts, [&](const idx_t part) {
    idx_t keys = 0;
    for (const auto& run : _runs) {
      keys += run->parts[part].size();
    }
    KeyRowsMap linked;
    linked.reserve(std::min(keys, MOST_KEYS));
    for (const auto& run : _runs) {
      for (const auto& [key, rows] : run->parts[part]) {
        Append(linked, key, rows);
      }
      irs::containers::FreeMemory(run->parts[part]);
    }
  });
}

}  // namespace duckdb
