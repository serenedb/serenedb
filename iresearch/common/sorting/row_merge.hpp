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
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/common/sorting/key_columns.hpp"
#include "iresearch/common/sorting/row_format.hpp"
#include "iresearch/common/sorting/row_pieces.hpp"
#include "iresearch/common/sorting/spilled_run.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/ordering/merge_parts.hpp"
#include "iresearch/utils/ordering/sort_keys.hpp"
#include "iresearch/utils/ordering/sorted_merge.hpp"

namespace irs {

using SortedPieces = std::vector<std::shared_ptr<SortedPiece>>;
using SpilledRuns = std::vector<std::shared_ptr<const SpilledRun>>;

std::vector<KeyRange> RangesOf(size_t keys, const SortedPieces& pieces,
                               const SpilledRuns& runs);
size_t RoundLeast(const SortedPieces& pieces);

struct MergeParts {
  size_t count = 1;
  size_t exact_rows = 0;
};

class RowMerge {
 public:
  RowMerge(duckdb::ClientContext& context, const RowFormat& format,
           SortedPieces pieces, SpilledRuns runs, MergeParts parts);

  RowMerge(const RowMerge&) = delete;
  RowMerge& operator=(const RowMerge&) = delete;

  size_t Parts() const { return _parts; }
  bool HasRuns() const { return !_runs.empty(); }
  SortedPiece Join(RowCopier& copier);
  const std::vector<KeyRange>& Ranges() const { return _ranges; }

  class Scan;

 private:
  using Item = ordering::WordRow;
  using Keys = RowFormat::Plan::Keys;
  using Border = ordering::Border<Item>;
  using Sample = ordering::Sample<Item>;

  using RowCounts = ScratchVector<size_t>;

  struct Edge {
    Border border;
    RowCounts rows;
    duckdb::AllocatedData kept;
  };

  struct SharedEdge {
    absl::Mutex mutex;
    std::optional<Edge> edge;
    std::atomic<bool> is_known = false;
  };

  class PartSource {
   public:
    using Item = RowMerge::Item;
    using Keys = RowMerge::Keys;

    PartSource(const RowMerge& merge, size_t part);

    Keys SortKeys() const { return _merge._plan.SortKeys(); }
    size_t Depth() const { return 0; }
    size_t Inputs() const { return _inputs.size(); }
    size_t Known(size_t input) const {
      const Input& from = _inputs[input];
      return from.reader ? from.reader->Known() : from.size;
    }
    bool Ended(size_t input) const {
      const Input& from = _inputs[input];
      return !from.reader || from.reader->Ended();
    }
    size_t Size(size_t input) const { return _inputs[input].size; }
    size_t Number(size_t input) const { return _inputs[input].number; }
    size_t Place(size_t input, size_t row) const {
      return _inputs[input].begin + row;
    }
    size_t First() const { return _first; }
    size_t RoundRows() const;
    std::vector<Border> Borders() const;
    Item Least(size_t input) const;
    void Expect(size_t input, size_t begin, size_t count) const;
    void Prefetch(size_t input, const Item* items, size_t count) const;
    void Recycle();

    size_t RowsFrom(size_t input, size_t begin, size_t count, Item* to) const;
    Item At(size_t input, size_t row) const;
    size_t Load(size_t input, size_t kept, size_t begin, size_t count,
                Item* to);

    bool Continues(const Item& before, const Item& after) const {
      return after.row == before.row + _merge._format.Width();
    }

   private:
    struct Input {
      size_t number;
      size_t size;
      SortedPiece* piece = nullptr;
      size_t begin = 0;
      size_t kept = 0;
      size_t released = 0;
      const SpilledRun* run = nullptr;
      size_t first_page = 0;
      size_t end_page = 0;
      std::unique_ptr<RunReader> reader;
    };

    RunReader::Cut CutPage(const Input& from, size_t page, uint64_t rows) const;
    static void Release(Input& from);

    const RowMerge& _merge;
    const Edge* _from;
    const Edge* _until;
    std::vector<Input> _inputs;
    size_t _first = 0;
  };

  Item ItemOf(uint64_t row) const;
  Item ItemOf(const SpilledPage& page) const {
    return ItemOf(reinterpret_cast<uintptr_t>(page.first_row.get()));
  }
  template<typename Row, typename ItemOf>
  void LoadKeys(std::span<Row> rows, ItemOf item_of) const;
  bool HoldsStartTexts(const SortedPiece& piece) const;
  void LoadWords(const SortedPiece* piece, size_t at, size_t count,
                 Item* to) const;
  std::vector<Sample> SamplesEvery(size_t step) const;
  size_t RankError(size_t step) const;
  const Edge* EdgeBefore(size_t part) const;
  const RowCounts* KnownRowsBefore(size_t edge) const;
  Edge ExactEdge(size_t rank) const;
  std::vector<Border> RowsBetween(const RowCounts& begins,
                                  const RowCounts& ends,
                                  HeldPages& pages) const;
  RowCounts RowsNear(size_t rank, HeldPages& pages) const;
  bool IsBefore(const Border& row, const Border& border) const;
  RowCounts RowsBefore(const Border& border,
                       const RowCounts* least = nullptr) const;
  RowCounts RowsBefore(const Border& border, HeldPages& pages) const;
  size_t RowsBefore(size_t input, uint64_t rows, const SpilledPage& page,
                    const Border& border) const;
  size_t PagesBefore(const SpilledRun& run, size_t input,
                     const Border& border) const;

  duckdb::ClientContext& _context;
  duckdb::Allocator& _allocator;
  const RowFormat& _format;
  SortedPieces _pieces;
  SpilledRuns _runs;
  std::vector<KeyRange> _ranges;
  RowFormat::Plan _plan;
  size_t _exact_rows;
  size_t _round_least;
  size_t _rows = 0;
  size_t _parts = 1;
  size_t _rank_error = 0;
  std::vector<Sample> _samples;
  std::vector<duckdb::AllocatedData> _kept_samples;
  std::vector<Border> _borders;
  std::unique_ptr<SharedEdge[]> _edges;
  bool _consumes = false;
};

class RowMerge::Scan {
 public:
  Scan(const RowMerge& merge, size_t part);

  size_t First() const { return _source.First(); }
  size_t Next(std::span<ordering::WordRow> rows);

 private:
  bool Fetch();
  size_t Take(std::span<ordering::WordRow> to);

  PartSource _source;
  std::optional<ordering::SortedMerge<PartSource>> _merge;
  ordering::MergedRows<ordering::WordRow> _given;
};

}  // namespace irs
