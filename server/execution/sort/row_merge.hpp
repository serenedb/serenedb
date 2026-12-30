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
#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sort/border.hpp"
#include "iresearch/utils/sort/key_columns.hpp"
#include "iresearch/utils/sort/keys.hpp"
#include "iresearch/utils/sort/sorted_merge.hpp"
#include "iresearch/utils/system/cache_sizes.hpp"
#include "server/execution/sort/row_format.hpp"
#include "server/execution/sort/row_pages.hpp"
#include "server/execution/sort/row_pieces.hpp"
#include "server/execution/sort/spilled_run.hpp"

namespace irs {

using SortedPieces = TrackedVector<SortedPiece>;
using SpilledRuns = TrackedVector<SpilledRun>;

inline size_t CachedBytes(size_t threads) {
  constexpr size_t kMost = 6 * kOwnCache;
  return std::min(CacheOfThread(threads), kMost);
}

std::vector<KeyRange> RangesOf(size_t keys, const SortedPieces& pieces,
                               const SpilledRuns& runs);
size_t RoundRowsOf(size_t row_bytes, size_t inputs, size_t threads);

struct RowRange {
  size_t begin = 0;
  size_t end = std::numeric_limits<size_t>::max();
};

struct MergeParts {
  size_t count = 1;
  size_t exact_rows = 0;
  size_t batch_rows = std::numeric_limits<size_t>::max();
  RowRange range;
};

class RowMerge {
 public:
  RowMerge(duckdb::ClientContext& context, const RowFormat& format,
           SortedPieces pieces, SpilledRuns runs, MergeParts parts);

  ~RowMerge();

  RowMerge(const RowMerge&) = delete;
  RowMerge& operator=(const RowMerge&) = delete;

  bool CanSplit() const { return _exact_rows == 0 && !HasRuns(); }
  void SplitInto(size_t parts);

  size_t Parts() const { return _parts; }
  size_t Pieces() const { return _pieces.size(); }
  size_t Rows() const { return _range.end - _range.begin; }
  size_t BatchOf(size_t part, size_t row) const {
    return _exact_rows == 0 ? part : (part * _exact_rows + row) / _batch_rows;
  }
  bool HasRuns() const { return !_runs.empty(); }
  size_t FreedBytes() const {
    return _freed_bytes.load(std::memory_order_relaxed);
  }
  const std::vector<KeyRange>& Ranges() const { return _ranges; }
  SortedPieces TakePieces() { return std::move(_pieces); }

  class Scan;

 private:
  using Item = ordering::WordRow;
  using Keys = RowFormat::Plan::Keys;
  using Border = ordering::Border<Item>;
  using Sample = ordering::Sample<Item>;

  struct Slice {
    size_t input;
    size_t begin;
    size_t end;
    size_t reach = 0;
  };

  using Slices = TrackedVector<Slice>;

  struct PageCount {
    size_t least;
    size_t most;
  };

  struct Edge {
    Border border;
    TrackedVector<size_t> rows;
    duckdb::AllocatedData kept;
  };

  struct RowCount {
    TrackedVector<size_t> least;
    TrackedVector<size_t> most;
  };

  struct SharedEdge {
    absl::Mutex mutex;
    std::shared_ptr<const Edge> edge;
    TrackedVector<duckdb::AllocatedData> first_pages;
  };

  struct Searches {
    size_t count = 0;
    std::shared_ptr<const Edge> from;
  };

  struct Finished {
    absl::Mutex mutex;
    size_t parts ABSL_GUARDED_BY(mutex) = 0;
    size_t freed_parts ABSL_GUARDED_BY(mutex) = 0;
    std::shared_ptr<const Edge> edge ABSL_GUARDED_BY(mutex);
    std::map<
      size_t, std::shared_ptr<const Edge>, std::less<>,
      TrackedAllocator<std::pair<const size_t, std::shared_ptr<const Edge>>>>
      later ABSL_GUARDED_BY(mutex);
    std::map<size_t, Searches, std::less<>,
             TrackedAllocator<std::pair<const size_t, Searches>>>
      searches ABSL_GUARDED_BY(mutex);
    TrackedVector<size_t> passed_pages ABSL_GUARDED_BY(mutex);
  };

  struct Unneeded {
    TrackedVector<duckdb::AllocatedData> blocks;
    TrackedVector<std::shared_ptr<duckdb::TemporaryRunFile>> files;
  };

  class PartSource {
   public:
    using Item = RowMerge::Item;
    using Keys = RowMerge::Keys;

    PartSource(RowMerge& merge, size_t part);

    const RowMerge& Merge() const { return _merge; }
    Keys SortKeys() const { return _merge._plan.SortKeys(); }
    size_t Inputs() const { return _inputs.size(); }
    size_t Known(size_t input) const {
      const Input& from = _inputs[input];
      return from.run ? from.run->reader.Known() : from.size;
    }
    bool Ended(size_t input) const {
      const Input& from = _inputs[input];
      return !from.run || from.run->reader.Ended();
    }
    size_t Size(size_t input) const { return _inputs[input].size; }
    size_t Number(size_t input) const { return _inputs[input].number; }
    size_t Place(size_t input, size_t row) const {
      return _inputs[input].begin + row;
    }
    size_t First() const;
    size_t RoundRows() const {
      return RoundRowsOf(_merge._row_bytes, _inputs.size(), _merge._threads);
    }
    bool Borders(std::vector<Border>& borders) const;
    Item Least(size_t input) const;
    void Prefetch(const Item* items, size_t count) const;
    void Forget();
    void Finish() { _merge.FinishPart(_part, _until); }

    size_t RowsFrom(size_t input, size_t begin, size_t count, Item* to) const;
    Item At(size_t input, size_t row) const;
    void Locate(std::span<ordering::InputRows> rows, Item* to);
    void LoadLocated(std::span<const ordering::InputRows> rows,
                     Item* items) const;

   private:
    struct RunPages {
      RunPages(const RowMerge& merge, const SpilledRun& run, size_t first,
               size_t end, duckdb::AllocatedData first_page)
        : run{run}, first{first}, end{end}, reader{merge._context,
                                                   merge._allocator,
                                                   merge._format,
                                                   run,
                                                   first,
                                                   end,
                                                   std::move(first_page)} {}

      const SpilledRun& run;
      size_t first;
      size_t end;
      RunReader reader;
    };

    struct Input {
      uint64_t first_row = 0;
      const uint64_t* addresses = nullptr;
      const uint64_t* words = nullptr;
      size_t size;
      std::unique_ptr<RunPages> run;
      const SortedPiece* piece = nullptr;
      size_t number;
      size_t begin;
    };

    void ReadPages(Input& from, size_t kept, size_t begin);
    RunReader::Cut CutPage(const Input& from, size_t page, uint64_t rows) const;

    RowMerge& _merge;
    const size_t _part;
    const std::shared_ptr<const Edge> _from;
    const std::shared_ptr<const Edge> _until;
    TrackedVector<Input> _inputs;
  };

  template<typename Row, typename ItemOf>
  void LoadKeys(std::span<Row> rows, ItemOf item_of) const;
  bool HoldsWords(const SortedPiece& piece) const;
  void LoadHeldWords(const SortedPiece& piece, size_t at, size_t count,
                     Item* to) const;
  void LoadWords(Item* items, size_t count) const;
  bool IsBefore(const Border& row, const Border& border) const {
    return ordering::BorderOrder(_plan.SortKeys().LessFrom(0))(row, border);
  }
  Slices AllRows() const;
  static size_t CountRows(const Slices& slices);
  bool HasPagesThatStartAlike() const;
  TrackedVector<Sample> SampleRows(const Slices& slices, size_t step) const;
  std::shared_ptr<const Edge> EdgeBefore(size_t part, const Edge* from) const;
  TrackedVector<duckdb::AllocatedData> TakeFirstPages(size_t part) const;
  Edge FindEdge(size_t part, HeldPages& pages) const;
  Edge FindEdge(size_t part, const Edge* from, HeldPages& pages) const;
  Edge ExactEdge(size_t rank, const Edge* from, HeldPages& pages) const;
  bool NarrowTo(size_t rank, size_t wanted_samples, Slices& around,
                HeldPages& pages) const;
  bool NarrowByPage(size_t rank, Slices& around) const;
  size_t RankError(const Slices& slices, size_t step) const;
  TrackedVector<Border> RowsOf(const Slices& slices, HeldPages& pages) const;
  TrackedVector<size_t> RowsBefore(const Border& border,
                                   const Edge* from) const;
  TrackedVector<size_t> RowsBefore(const Border& border, const Slices& around,
                                   HeldPages& pages) const;
  RowCount RowsNear(const Border& border, const Slices& around) const;
  void SearchPieces(const Border& border, std::span<const Slice> pieces,
                    TrackedVector<size_t>& rows) const;
  size_t RowsBefore(const Slice& slice, const Border& border,
                    HeldPages& pages) const;
  size_t RowsBefore(size_t input, uint64_t rows, const SpilledPage& page,
                    const Border& border) const;
  PageCount PagesNear(const SpilledRun& run, size_t input,
                      const Border& border) const;
  size_t PagesBefore(const SpilledRun& run, size_t input, const Border& border,
                     PageRange within, HeldPages& pages) const;
  size_t FirstPage(const SpilledRun& run, size_t input, const Edge& from,
                   HeldPages& pages) const;
  size_t EndPage(const SpilledRun& run, size_t input, const Edge& until,
                 HeldPages& pages) const;
  size_t PassedPages(const SpilledRun& run, size_t input,
                     const Edge& edge) const;
  bool FreesFinishedRows() const {
    return HasRuns() || absl::c_any_of(_pieces, &SortedPiece::IsInBlocks);
  }
  void FinishPart(size_t part, std::shared_ptr<const Edge> until);
  Unneeded TakeUnneeded(Finished& finished, const Edge* edge)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(finished.mutex);

  duckdb::ClientContext& _context;
  duckdb::Allocator& _allocator;
  const RowFormat& _format;
  const size_t _threads;
  SortedPieces _pieces;
  SpilledRuns _runs;
  std::vector<KeyRange> _ranges;
  RowFormat::Plan _plan;
  size_t _exact_rows;
  size_t _batch_rows;
  RowRange _range;
  size_t _rows = 0;
  size_t _row_bytes;
  bool _pages_start_alike;
  size_t _parts = 1;
  std::shared_ptr<const Edge> _first;
  std::shared_ptr<const Edge> _last;
  std::vector<Border> _borders;
  bool _holds_words;
  std::unique_ptr<SharedEdge[]> _edges;
  const std::unique_ptr<Finished> _finished;
  std::atomic<size_t> _freed_bytes{0};
};

class RowMerge::Scan {
 public:
  using Buffers = ordering::SortedMerge<PartSource>::Buffers;

  Scan(RowMerge& merge, size_t part, Buffers& buffers);

  size_t First() const { return _source.First(); }
  size_t Next(std::span<ordering::WordRow> rows);
  size_t Next(RowGatherer& gatherer, duckdb::DataChunk& to,
              size_t most = STANDARD_VECTOR_SIZE);
  void Forget() { _source.Forget(); }
  void Finish() { _source.Finish(); }
  void WritePages(PageWriter& writer);
  SortedPiece WritePiece();

 private:
  bool Fetch();
  size_t NextWords(std::span<ordering::WordRow> rows);
  template<typename Use>
  size_t Take(size_t count, Use use);
  size_t Peek(std::span<duckdb::data_ptr_t> rows) const;

  PartSource _source;
  std::optional<ordering::SortedMerge<PartSource>> _merge;
  ordering::MergedRows<ordering::WordRow> _given;
  size_t _left_in_batch;
};

}  // namespace irs
