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

#include <atomic>
#include <cstddef>
#include <list>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "iresearch/io/buffer/temporary_memory_manager.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/execution/sort/known_rows.hpp"
#include "server/execution/sort/row_format.hpp"
#include "server/execution/sort/row_merge.hpp"
#include "server/execution/sort/row_pieces.hpp"
#include "server/execution/sort/spilled_run.hpp"

namespace irs {

class RowSorter {
 public:
  enum class Reader : uint8_t {
    PassesRowsOn,
    KeepsRows,
  };

  RowSorter(duckdb::ClientContext& context, const RowFormat& format,
            KnownRows* known, size_t expected_rows, Reader reader);

  RowSorter(const RowSorter&) = delete;
  RowSorter& operator=(const RowSorter&) = delete;

  struct UnitSize {
    size_t bytes = 0;
    size_t rows = 0;
  };

  struct Local {
    explicit Local(RowSorter& sorter)
      : unit{std::in_place, sorter._format, sorter._allocator},
        points{sorter._allocator} {
      sorter._collecting.fetch_add(1, std::memory_order_relaxed);
    }

    std::optional<RowUnit> unit;
    UnitSize unit_size;
    TrackedVector<KnownRows::Point> points;
    SortedPieces pieces;
    size_t pieces_bytes = 0;
    RowMerge::Scan::Buffers buffers;
  };

  void Append(Local& local, duckdb::DataChunk& rows);
  void Finish(Local& local);

  std::vector<KeyRange> Ranges() const;

  size_t SortedRows() const {
    return _sorted_rows.load(std::memory_order_relaxed);
  }
  double SortedPart() const;

  struct Merging {
    std::unique_ptr<RowMerge> merge;
    std::unique_ptr<duckdb::TemporaryMemoryState> memory;
    size_t needed_bytes = 0;
    size_t chunk_rows = 0;
    size_t row_bytes = 0;
    size_t output_row_bytes = 0;
    size_t output_page_bytes = 0;
    size_t page_bytes = 0;
    size_t threads = 0;

    size_t RoomFor(duckdb::ClientContext& context, size_t bytes) const;
    size_t SplitForOneReader(duckdb::ClientContext& context);
    size_t ThreadsThatCollect(duckdb::ClientContext& context) const;
  };

  Merging StartMerge(size_t batch_rows, RowRange range);
  bool CanSpill() const { return _can_spill; }
  bool TakesMoreThan(size_t share_of_limit) const {
    return _can_spill && _sorted_bytes.load(std::memory_order_relaxed) >
                           _memory_limit / share_of_limit;
  }

 private:
  struct SpillJob {
    std::unique_ptr<RowMerge> merge;
    std::shared_ptr<RunFiles> files;
    size_t page_bytes;
    size_t bytes;
    size_t held_bytes;
    size_t freed_bytes = 0;
    TrackedVector<TrackedVector<SpilledPage>> pages;
    size_t next;
    size_t left;
  };

  struct SpillPart {
    std::shared_ptr<SpillJob> job;
    size_t part;
  };

  struct SpillPlan {
    SortedPieces pieces;
    SpilledRuns runs;
    size_t bytes = 0;
    bool disk_is_full = false;
  };

  size_t ThreadShare() const { return _memory->GetReservation() / _threads; }
  bool LeavesCache() const {
    return _sorted_bytes.load(std::memory_order_relaxed) >= kSharedCache;
  }
  bool TakesBlocks() const {
    constexpr size_t kFewOfLimit = 4;
    return _has_spilled.load(std::memory_order_relaxed) ||
           (!_format.RowsStay() && TakesMoreThan(kFewOfLimit));
  }
  size_t HeldCopies() const {
    return _format.RowsStay() && !TakesBlocks() ? 1 : 2;
  }
  size_t CollectedRowBytes() const {
    return std::max(RowBytes(), _format.Width());
  }
  size_t HeldRowBytes() const {
    return HeldCopies() * CollectedRowBytes() +
           RowUnit::BytesBesideRow(_format);
  }
  UnitSize NextUnit() const;
  size_t PageBytes() const;
  size_t CollectingBytes(size_t unit_rows) const {
    return _collecting.load(std::memory_order_relaxed) * unit_rows *
           HeldRowBytes();
  }
  size_t CollectingBytes() const {
    return CollectingBytes(
      std::max<size_t>(NextUnit().rows, STANDARD_VECTOR_SIZE));
  }
  size_t KeptBytes() const;
  size_t MergingBytes(size_t runs) const ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  size_t WritingBytes() const;
  size_t RunsPerThread() const;
  size_t MostRuns() const;
  size_t RowBytes() const;
  size_t PartRows(size_t pieces, size_t runs) const;
  size_t CountParts(size_t rows, size_t part_rows, size_t per_thread) const;

  bool IsFull(const Local& local, size_t chunk_bytes) const;
  void SortUnit(Local& local, RowUnit::Rows rows);
  size_t CountUnit(Local& local) const;
  void CutPieces(Local& local);
  size_t MissingMemory(const Local& local) const;
  void AddPieces(Local& local);
  void MakeRoomToMerge();

  std::optional<std::string> Bound() const {
    return _known ? _known->Boundary().Key().Newest() : std::nullopt;
  }
  std::optional<std::string> BoundToCut() const;
  bool IsInside(uint64_t row, const std::string& bound) const {
    return _format.SortKeyOf(row) <= bound;
  }
  template<typename RowOf>
  size_t RowsInside(const std::optional<std::string>& bound, size_t rows,
                    const RowOf& row_of) const;

  void AskForMemory() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  size_t RoomForPieces() const;
  bool HasRoomFor(size_t used) const;
  size_t SpillStep() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  SortedPieces TakeSmallPieces() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  void JoinPieces(Local& local, SortedPieces pieces);
  SpillPlan PlanSpill(size_t wanted) ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  SpillPlan TakePieces(size_t count) ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  SpillPlan PlanJoin() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  void StartJob(SpillPlan plan) ABSL_LOCKS_EXCLUDED(_mutex);
  size_t NotFreed(size_t bytes) const ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  size_t RoomOnDisk() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  std::shared_ptr<RunFiles> FilesFor(size_t bytes)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  bool HasFreePart() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  std::optional<SpillPart> TakePart() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  void Help(Local& local);
  void WritePart(Local& local, const SpillPart& part);
  void FinishJob(const std::shared_ptr<SpillJob>& job);
  void CutRuns(TrackedVector<SpilledPage>& cut)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);

  duckdb::ClientContext& _context;
  const RowFormat& _format;
  KnownRows* const _known;
  const size_t _expected_rows;
  const Reader _reader;
  duckdb::Allocator& _allocator;
  const size_t _threads;
  const bool _can_spill;
  const bool _always_spills;
  std::unique_ptr<duckdb::TemporaryMemoryState> _memory;
  const size_t _memory_limit;
  std::atomic<bool> _has_spilled{false};
  std::atomic<size_t> _sorted_rows{0};
  std::atomic<size_t> _sorted_bytes{0};
  std::atomic<size_t> _collecting{0};
  std::atomic<size_t> _unit_rows{0};

  mutable absl::Mutex _mutex;
  SortedPieces _pieces ABSL_GUARDED_BY(_mutex);
  std::atomic<size_t> _piece_count{0};
  size_t _joined ABSL_GUARDED_BY(_mutex) = 0;
  SpilledRuns _runs ABSL_GUARDED_BY(_mutex);
  std::list<std::shared_ptr<SpillJob>,
            TrackedAllocator<std::shared_ptr<SpillJob>>>
    _jobs ABSL_GUARDED_BY(_mutex){_allocator};
  std::shared_ptr<RunFiles> _files ABSL_GUARDED_BY(_mutex);
  size_t _in_files ABSL_GUARDED_BY(_mutex) = 0;
  std::atomic<size_t> _used{0};
  size_t _spilling ABSL_GUARDED_BY(_mutex) = 0;
  size_t _spilled ABSL_GUARDED_BY(_mutex) = 0;
  std::atomic<size_t> _asked_until{0};
  bool _failed ABSL_GUARDED_BY(_mutex) = false;
};

}  // namespace irs
