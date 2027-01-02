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

#include <absl/functional/any_invocable.h>
#include <absl/functional/function_ref.h>

#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/formats/column/patch.hpp"
#include "iresearch/index/docs_mask/doc_removal.hpp"
#include "iresearch/index/docs_mask/document_mask.hpp"
#include "iresearch/index/segment/segment.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/index/segment/writer.hpp"
#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/utils/compression/frames.hpp"
#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/catalog/column_id.hpp"
#include "server/catalog/oid.hpp"
#include "server/storage/file_manifest.hpp"
#include "server/storage/store_version.hpp"

namespace sdb::search {

inline constexpr Tick kAllApplied = std::numeric_limits<Tick>::max();

inline constexpr uint32_t kPieceTierBits = 3;
inline constexpr uint32_t kPieceFanIn = uint32_t{1} << kPieceTierBits;

inline uint32_t PieceDocsMax() noexcept {
  SDB_IF_FAILURE("piece_100_docs_max") { return 100; }
  return irs::doc_limits::kMaxDocs;
}

constexpr uint64_t OwnRowsId(uint64_t generation) noexcept {
  return std::numeric_limits<uint64_t>::max() - generation;
}

void MergePatches(irs::TrackedVector<irs::FieldPatch>& patches,
                  std::span<const irs::FieldPatch> added,
                  irs::Parallel parallel = irs::Serial);
void SlicePatches(std::span<const irs::FieldPatch> patches, uint64_t first,
                  uint64_t end, irs::TrackedVector<irs::FieldPatch>& out);

struct HeldSegment {
  irs::WrittenSegment written;
  NumbersPtr holds;
  RowRuns runs;
};

using ChunkVisit = absl::FunctionRef<void(duckdb::DataChunk& chunk)>;

struct LoggedRows {
  uint64_t first = 0;
  std::vector<connector::ColumnId> columns;
  size_t chunks = 0;
  absl::AnyInvocable<void(ChunkVisit visit) const> scan;
  irs::compression::Compressed staged;
};

using StagedValues =
  irs::TrackedVector<std::shared_ptr<const irs::compression::Compressed>>;

struct SegmentDelta {
  uint64_t segment = 0;
  std::shared_ptr<const irs::DocumentMask> deleted;
  irs::TrackedVector<irs::FieldPatch> patches;
  std::shared_ptr<const irs::DocumentMask> patched;
  StagedValues staged;
};

struct StoreDelta {
  std::optional<uint64_t> insertion_order;
  uint64_t first_place = 0;
  bool any_order = false;
  irs::TrackedVector<uint64_t> drop;
  uint64_t drop_memory = 0;
  irs::TrackedVector<irs::SegmentEntry> add;
  irs::TrackedVector<std::shared_ptr<const RowRuns>> runs;
  std::vector<LoggedRows> rows;
  irs::TrackedVector<SegmentDelta> segments;
  irs::TrackedVector<SegmentDelta> pieces;
  std::shared_ptr<const FileManifest> manifest;
};

bool Empty(const StoreDelta& delta) noexcept;

struct SegmentPatch {
  uint64_t segment = 0;
  irs::TrackedVector<irs::FieldPatch> fields;
  bool same_rows = false;
  irs::TrackedVector<std::shared_ptr<const irs::DocumentMask>> rows;
  StagedValues staged;
};

void UniteRows(SegmentPatch& patch);

void AddSegmentPatch(irs::TrackedVector<SegmentPatch>& patches,
                     uint64_t segment, irs::field_id field,
                     const duckdb::LogicalType& type,
                     std::span<const uint64_t> rows,
                     const duckdb::Vector& values);

class SegmentPatchBuilder {
 public:
  struct Column {
    irs::field_id field = 0;
    duckdb::LogicalType type;
  };

  explicit SegmentPatchBuilder(std::vector<Column> columns)
    : _columns{std::move(columns)} {}

  void Add(uint64_t segment, std::span<const uint64_t> rows,
           absl::FunctionRef<duckdb::Vector(size_t column)> values);
  bool Empty() const noexcept { return _segments.empty(); }
  irs::TrackedVector<SegmentPatch> Finish() &&;

 private:
  struct Segment {
    uint64_t segment = 0;
    irs::TrackedVector<irs::ColumnPatch::Builder> columns;
  };

  std::vector<Column> _columns;
  irs::TrackedVector<Segment> _segments;
  size_t _last = 0;
};

irs::DocumentMask PatchedDocs(const SegmentPatch& patch);
void MergeSegmentPatches(irs::TrackedVector<SegmentPatch>& into,
                         irs::TrackedVector<SegmentPatch>&& added);
void CarrySegmentPatches(irs::TrackedVector<SegmentPatch>& patches,
                         uint64_t source, std::span<const irs::DocMap> maps);

struct StoreRead {
  std::shared_ptr<const StoreVersion> state;
  std::unique_ptr<const StoreVersion> own;

  const StoreVersion& Version() const noexcept { return own ? *own : *state; }
};

size_t VersionBytes(const StoreVersion& state) noexcept;
irs::TrackedVector<SegmentPatch> ResolvePatches(
  const StoreVersion& state, irs::TrackedVector<SegmentPatch>&& patches);

struct RemovalRun {
  std::shared_ptr<const irs::DocRemoval> rows;
  size_t count = 1;
};

std::shared_ptr<const irs::DocRemoval> FinishRemoval(
  irs::TrackedFlatHashMap<uint64_t, irs::DocumentMaskBuilder>&& mapped);
void AppendRemoval(irs::TrackedVector<RemovalRun>& removals,
                   std::shared_ptr<const irs::DocRemoval> rows);
void UniteRemovals(irs::TrackedVector<RemovalRun>& removals, size_t first = 0);

struct OwnWrites {
  const std::shared_ptr<const irs::Segment>* rows = nullptr;
  const HeldSegment* piece = nullptr;
  std::span<const HeldSegment> segments;
  std::span<const RemovalRun> removals;
  std::span<const SegmentPatch> patches;
  bool insertion_order = false;
};

inline bool HasOwn(const OwnWrites& own) noexcept {
  return !own.removals.empty() || own.piece || !own.segments.empty() ||
         !own.patches.empty() || own.rows;
}

struct StoreCommit {
  HeldSegment piece;
  irs::TrackedVector<HeldSegment> segments;
  std::shared_ptr<const irs::DocRemoval> removal;
  irs::TrackedVector<SegmentPatch> patches;
  std::shared_ptr<const FileManifest> manifest;
  bool replaces_rows = false;
  bool insertion_order = false;

  std::span<const irs::DocRemoval::Group> Removed() const noexcept {
    return removal ? std::span{removal->groups}
                   : std::span<const irs::DocRemoval::Group>{};
  }
};

class LiveSegments {
 public:
  struct Segment {
    const irs::SegmentView* segment = nullptr;
    const irs::DocumentMask* removed = nullptr;
  };

  LiveSegments(std::shared_ptr<const StoreVersion> state,
               std::span<const RemovalRun> removals);

  const std::shared_ptr<const StoreVersion>& State() const noexcept {
    return _state;
  }
  const irs::TrackedVector<Segment>& Segments() const noexcept {
    return _segments;
  }
  const Segment* Find(uint64_t id) const noexcept;
  const irs::DocumentMask* Removed(uint64_t id) const noexcept {
    return irs::FindIn(_removed, id);
  }

 private:
  std::shared_ptr<const StoreVersion> _state;
  irs::TrackedFlatHashMap<uint64_t, irs::DocumentMask> _removed;
  irs::TrackedVector<Segment> _segments;
};

}  // namespace sdb::search
