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

#include <absl/container/inlined_vector.h>

#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/index/docs_mask/doc_removal.hpp"
#include "iresearch/index/docs_mask/document_mask.hpp"
#include "iresearch/index/merge/key_merge.hpp"
#include "iresearch/index/segment/segment.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/distinct.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sync/lazy.hpp"
#include "server/storage/file_manifest.hpp"
#include "server/storage/index_form.hpp"
#include "server/storage/layout.hpp"
#include "server/storage/version_chain.hpp"

namespace sdb::search {

struct PatchedRows {
  PatchedRows(Tick tick_p, std::shared_ptr<const irs::DocumentMask> rows_p);

  bool Intersects(const irs::DocumentMask& docs, irs::doc_id_t docs_first,
                  irs::doc_id_t docs_last) const noexcept;
  std::shared_ptr<const irs::DocumentMask> Rows() const;

  Tick tick;
  irs::doc_id_t first;
  irs::doc_id_t last;
  std::shared_ptr<const irs::DocumentMask> rows;
};

class PatchHistory {
 public:
  void Add(Tick tick, std::shared_ptr<const irs::DocumentMask> rows);
  bool Settled(Tick oldest) const noexcept {
    return !_runs.empty() && _runs.front()->front().tick <= oldest;
  }
  void ForgetSettled(Tick oldest);

  bool VisitAfter(Tick snapshot, const auto& visit) const {
    for (auto run = _runs.rbegin(); run != _runs.rend(); ++run) {
      for (auto it = (*run)->rbegin(); it != (*run)->rend(); ++it) {
        if (it->tick <= snapshot) {
          return true;
        }
        if (!visit(*it)) {
          return false;
        }
      }
    }
    return true;
  }

 private:
  using Run =
    absl::InlinedVector<PatchedRows, 1, irs::TrackedAllocator<PatchedRows>>;
  using SharedRun = std::shared_ptr<const Run>;
  absl::InlinedVector<SharedRun, 1, irs::TrackedAllocator<SharedRun>> _runs;
};

struct RowRun {
  uint64_t row = 0;
  uint64_t place = 0;
};

using RowRuns = std::vector<RowRun>;

std::shared_ptr<const RowRuns> OneRun(uint64_t place);

template<typename Visit>
void ForEachRun(const RowRuns& runs, uint64_t rows, Visit&& visit) {
  for (size_t i = 0; i != runs.size(); ++i) {
    const auto end = i + 1 != runs.size() ? runs[i + 1].row : rows;
    visit(runs[i].row, end, runs[i].place);
  }
}

struct StoreEntry {
  irs::SegmentView View() const noexcept {
    return {*segment, deleted.get(), patches.get(), first};
  }
  uint64_t Id() const noexcept { return segment->Id(); }
  uint32_t Docs() const noexcept { return segment->Docs(); }
  bool Piece() const noexcept { return piece; }

  std::shared_ptr<const irs::Segment> segment;
  std::shared_ptr<const irs::DocumentMask> deleted;
  std::shared_ptr<const irs::SegmentPatches> patches;
  NumbersPtr holds;
  PatchHistory patched;
  std::shared_ptr<const RowRuns> runs;
  uint64_t first = 0;
  uint64_t deleted_bytes = 0;
  bool piece = false;
  irs::SortFootprint sort_footprint;
};

struct MovedSegment {
  Tick tick = 0;
  irs::TrackedVector<irs::DocMap> maps;
};

using MovedSegments =
  irs::TrackedFlatHashMap<uint64_t, std::shared_ptr<const MovedSegment>>;

struct FieldTermRange {
  irs::bytes_view min;
  irs::bytes_view max;
  uint64_t distinct = 0;
  uint64_t docs = 0;
};

class StoreVersion {
 public:
  StoreVersion() = default;
  StoreVersion(const StoreVersion& other)
    : entries{other.entries},
      moved{other.moved},
      layout{other.layout},
      manifest{other.manifest},
      tick{other.tick},
      written{other.written},
      arranged{other.arranged},
      memory_end{other.memory_end},
      first_place{other.first_place},
      insertion_order{other.insertion_order} {}
  StoreVersion& operator=(const StoreVersion&) = delete;

  void Seal(const StoreVersion* prev);
  void SealView();

  std::span<const irs::SegmentView> Segments() const noexcept { return _views; }
  uint64_t Docs() const noexcept { return _docs; }
  uint64_t LiveDocs() const noexcept { return _live; }
  uint64_t PatchedDocs() const noexcept { return _patched; }

  void Open() const;
  void LoadStats() const;
  void LoadColumnStats() const { LoadedColumns(); }
  void LoadTermStats() const { LoadedTerms(); }
  const duckdb::BaseStatistics* ColumnStats(irs::field_id field) const;
  const FieldTermRange* TermRange(irs::field_id field, irs::DictRef dict) const;

  irs::TrackedVector<std::shared_ptr<const StoreEntry>> entries;
  std::shared_ptr<const MovedSegments> moved;
  LayoutPtr layout;
  std::shared_ptr<const FileManifest> manifest;
  Tick tick = 0;
  Tick written = 0;
  Tick arranged = 0;
  uint64_t memory_end = 0;
  uint64_t first_place = 0;
  bool insertion_order = false;

 private:
  struct ColumnStatsEntry {
    std::unique_ptr<duckdb::BaseStatistics> merged;
    std::unique_ptr<duckdb::DistinctStatistics> distinct;
    std::unique_ptr<duckdb::BaseStatistics> published;
    uint64_t docs = 0;
  };
  struct SegmentTerms {
    const irs::TermReader* field = nullptr;
    irs::bytes_view min;
    irs::bytes_view max;
    uint64_t terms = 0;
    uint64_t docs = 0;
  };
  struct TermStats {
    irs::TrackedVector<SegmentTerms> segments;
    FieldTermRange range;
  };
  using Columns = irs::containers::FlatHashMap<irs::field_id, ColumnStatsEntry>;
  using Terms =
    irs::TrackedFlatHashMap<std::pair<irs::field_id, irs::DictRef>, TermStats>;

  void Count() noexcept;
  void UpdateStats(const StoreVersion& prev);
  struct ReplacedColumn {
    const irs::ColumnReader* before;
    const irs::ColumnReader* after;
  };

  void RecomputeLost(Columns& columns, std::span<const irs::SegmentView> added,
                     std::span<const irs::SegmentView> removed,
                     std::span<const ReplacedColumn> replaced) const;
  const Columns& LoadedColumns() const;
  const std::shared_ptr<const Terms>& LoadedTerms() const;
  Columns BuildColumns() const;
  Terms BuildTerms() const;
  void PublishColumns(Columns& columns) const;
  static void PublishTerms(Terms& terms);
  static void AddColumns(Columns& columns, const irs::SegmentView& segment);
  static void RemoveColumns(Columns& columns, const irs::SegmentView& segment);
  static void AddTerms(Terms& terms, const irs::SegmentView& segment,
                       bool keep_sorted);
  static void RemoveTerms(Terms& terms, const irs::SegmentView& segment);

  irs::TrackedVector<irs::SegmentView> _views;
  uint64_t _docs = 0;
  uint64_t _live = 0;
  uint64_t _patched = 0;
  irs::Lazy<Columns> _columns;
  irs::Lazy<std::shared_ptr<const Terms>> _terms;
};

class RowPlaces {
 public:
  explicit RowPlaces(const StoreVersion& version) noexcept
    : _version{version} {}

  uint64_t Of(uint64_t address) noexcept {
    if (address < _begin || _end <= address) {
      Find(address);
    }
    return address + _shift;
  }

 private:
  void Find(uint64_t address) noexcept;

  const StoreVersion& _version;
  uint64_t _begin = 0;
  uint64_t _end = 0;
  uint64_t _shift = 0;
};

}  // namespace sdb::search
