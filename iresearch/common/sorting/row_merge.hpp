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

#include <cstddef>
#include <cstdint>
#include <limits>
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

using SortedPieces = std::vector<SortedPiece>;
using SpilledRuns = std::vector<SpilledRun>;

std::vector<KeyRange> RangesOf(size_t keys, const SortedPieces& pieces,
                               const SpilledRuns& runs);
size_t RoundRowsOf(const RowFormat& format, const SortedPieces& pieces,
                   size_t inputs);

struct RowRange {
  size_t begin = 0;
  size_t end = std::numeric_limits<size_t>::max();
};

struct MergeParts {
  size_t count = 1;
  size_t exact_rows = 0;
  RowRange range;
};

class RowMerge {
 public:
  RowMerge(duckdb::ClientContext& context, const RowFormat& format,
           SortedPieces pieces, SpilledRuns runs, MergeParts parts);

  RowMerge(const RowMerge&) = delete;
  RowMerge& operator=(const RowMerge&) = delete;

  size_t Parts() const { return _parts; }
  size_t Rows() const { return _range.end - _range.begin; }
  bool HasRuns() const { return !_runs.empty(); }
  const std::vector<KeyRange>& Ranges() const { return _ranges; }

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
  };

  using Slices = std::vector<Slice>;

  struct Search : Slice {
    uint64_t low = 0;
    uint64_t high = ~uint64_t{0};

    size_t Middle() const { return begin + (end - begin) / 2; }
    size_t Guess(uint64_t word) const;
  };

  struct GuideRow {
    uint64_t word;
    size_t row;
  };

  struct Edge {
    Border border;
    std::vector<size_t> rows;
    duckdb::AllocatedData kept;
  };

  struct SharedEdge {
    absl::Mutex mutex;
    std::optional<Edge> edge;
  };

  class PartSource {
   public:
    using Item = RowMerge::Item;
    using Keys = RowMerge::Keys;

    PartSource(const RowMerge& merge, size_t part);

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
    size_t RoundRows() const;
    void Borders(std::vector<Border>& borders) const;
    Item Least(size_t input) const;
    void Prefetch(const Item* items, size_t count) const;
    void Forget();

    size_t RowsFrom(size_t input, size_t begin, size_t count, Item* to) const;
    Item At(size_t input, size_t row) const;
    void Load(std::span<ordering::InputRows> rows, Item* to);

   private:
    struct RunPages {
      RunPages(const SpilledRun& run, size_t first, size_t end,
               duckdb::ClientContext& context, duckdb::Allocator& allocator,
               const RowFormat& format)
        : run{run},
          first{first},
          end{end},
          reader{context, allocator, format, run, first, end} {}

      const SpilledRun& run;
      size_t first;
      size_t end;
      RunReader reader;
    };

    struct Input {
      size_t number;
      size_t begin;
      size_t size;
      const SortedPiece* piece = nullptr;
      std::unique_ptr<RunPages> run;
    };

    void ReadPages(Input& from, size_t kept, size_t begin);
    RunReader::Cut CutPage(const Input& from, size_t page, uint64_t rows) const;

    const RowMerge& _merge;
    const Edge* _from;
    const Edge* _until;
    std::vector<Input> _inputs;
  };

  Item ItemOf(uint64_t row) const;
  Item ItemOf(const SpilledPage& page) const {
    return ItemOf(reinterpret_cast<uintptr_t>(page.first_row.get()));
  }
  template<typename Row, typename ItemOf>
  void LoadKeys(std::span<Row> rows, ItemOf item_of) const;
  bool HoldsWords(const SortedPiece& piece) const;
  void KeepGuide(std::span<const Sample> samples);
  Search SearchByGuide(size_t input, uint64_t word) const;
  void LoadHeldWords(const SortedPiece& piece, size_t at, size_t count,
                     Item* to) const;
  void LoadWords(Item* items, size_t count) const;
  bool IsBefore(const Border& row, const Border& border) const;
  Slices AllRows() const;
  static size_t CountRows(const Slices& slices);
  std::vector<Sample> SampleRows(const Slices& slices, size_t step) const;
  const Edge* EdgeBefore(size_t part) const;
  Edge ExactEdge(size_t rank) const;
  void NarrowTo(size_t rank, size_t wanted_samples, Slices& around,
                HeldPages& pages) const;
  size_t RankError(const Slices& slices, size_t step) const;
  std::vector<Border> RowsOf(const Slices& slices, HeldPages& pages) const;
  std::vector<size_t> RowsBefore(const Border& border) const;
  std::vector<size_t> RowsBefore(const Border& border, const Slices& around,
                                 HeldPages& pages) const;
  void LoadScattered(std::span<const Search> searches,
                     std::span<const size_t> rows, Item* to) const;
  void SearchPieces(const Border& border, std::vector<Search> open,
                    std::vector<size_t>& rows) const;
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
  RowRange _range;
  size_t _rows = 0;
  size_t _parts = 1;
  std::optional<Edge> _first;
  std::optional<Edge> _last;
  std::vector<Border> _borders;
  std::vector<GuideRow> _guide;
  std::vector<size_t> _guide_ends;
  bool _holds_words;
  std::unique_ptr<SharedEdge[]> _edges;
};

class RowMerge::Scan {
 public:
  using Buffers = ordering::SortedMerge<PartSource>::Buffers;

  Scan(const RowMerge& merge, size_t part, Buffers& buffers);

  size_t First() const { return _source.First(); }
  size_t Next(std::span<ordering::WordRow> rows);
  size_t Next(RowGatherer& gatherer, duckdb::DataChunk& to);
  void Forget() { _source.Forget(); }

 private:
  bool Fetch();
  template<typename Use>
  size_t Take(size_t count, Use use);

  PartSource _source;
  std::optional<ordering::SortedMerge<PartSource>> _merge;
  ordering::MergedRows<ordering::WordRow> _given;
};

}  // namespace irs
