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

#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>

#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/parallel/shared_steps.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "server/function/window/counted_rows.hpp"
#include "server/function/window/index_sort.hpp"

namespace duckdb {

class WindowEqualRows {
  struct LinkedRows {
    idx_t first;
    idx_t last;
  };

  struct KeyRows {
    uint64_t key;
    LinkedRows rows;
  };

  using KeyRowsMap = irs::TrackedFlatHashMap<uint64_t, LinkedRows>;

  struct Run {
    idx_t begin;
    idx_t linked_from;
    KeyRowsMap linked;
    std::optional<LinkedRows> nulls;
    irs::TrackedVector<irs::ScratchVector<KeyRows>> parts;
    bool continues_partition;
    bool values_differ = false;
  };

 public:
  class Local {
   public:
    Local(ExecutionContext& context, const WindowEqualRows& equal_rows);

    void Sink(ExecutionContext& context, WindowEqualRows& equal_rows,
              DataChunk& chunk, idx_t row_idx, const WindowCountedRows& counted,
              InterruptState& interrupt);

   private:
    std::optional<WindowIndexSort::Local> _sort;
    optional_ptr<Run> _run;
    SelectionVector _selected;
  };

  WindowEqualRows(ClientContext& client, std::span<const LogicalType> types,
                  std::span<const column_t> columns, idx_t count,
                  optional_ptr<const ValidityMask> partition_mask,
                  bool links_next);

  void Finalize(ExecutionContext& context, InterruptState& interrupt);
  void KeepFirst(std::span<bool> rows,
                 absl::FunctionRef<void(idx_t begin, idx_t end)> kept);

  std::span<const idx_t> Previous() const { return _previous; }
  std::span<const idx_t> Next() const { return _next; }
  irs::ScratchVector<idx_t> TakePrevious() { return std::move(_previous); }

 private:
  class Sort;

  enum Step : uint8_t {
    ORDER_RUNS,
    SPLIT_RUNS,
    LINK_PARTS,
    KEEP_FIRST,
    FREE,
    STEPS,
  };

  static constexpr idx_t MOST_PARTS = 4096;
  static constexpr idx_t MOST_KEYS = 16384;
  static constexpr idx_t FEW_KEYS = MOST_KEYS / 8;

  static void Clear(KeyRowsMap& linked) {
    linked.erase(linked.begin(), linked.end());
  }

  Run& AddRun(idx_t begin);
  void AddToRun(Run& run, const uint64_t* keys, std::span<const sel_t> selected,
                idx_t row_idx, idx_t count);
  void Link(idx_t previous, idx_t row) {
    _previous[row] = previous + 1;
    if (!_next.empty()) {
      _next[previous] = row;
    }
  }
  void Append(LinkedRows& linked, LinkedRows rows) {
    Link(linked.last, rows.first);
    linked.last = rows.last;
  }
  void Append(std::optional<LinkedRows>& linked, LinkedRows rows) {
    if (linked) {
      Append(*linked, rows);
    } else {
      linked = rows;
    }
  }
  void Append(KeyRowsMap& linked, uint64_t key, LinkedRows rows);
  void AddToPart(Run& run, uint64_t key, LinkedRows rows) const;
  void Split(Run& run) const;
  void LinkByKey();

  const idx_t _count;
  const column_t _first_column;
  const optional_ptr<const ValidityMask> _partition_mask;
  irs::ScratchVector<idx_t> _previous;
  irs::ScratchVector<idx_t> _next;
  std::unique_ptr<WindowIndexSort> _sort;
  absl::Mutex _lock;
  irs::TrackedVector<std::unique_ptr<Run>> _runs;
  idx_t _parts;
  bool _is_linked = false;
  SharedSteps _steps{STEPS};
};

}  // namespace duckdb
