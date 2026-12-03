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
#include <absl/functional/any_invocable.h>
#include <absl/functional/function_ref.h>

#include <cstdint>
#include <duckdb/common/types/column/column_data_collection.hpp>
#include <iresearch/formats/column/column_patch.hpp>
#include <iresearch/index/doc_removal.hpp>
#include <iresearch/index/document_mask.hpp>
#include <iresearch/index/segment_patches.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/index/segment_writer.hpp>
#include <iresearch/utils/compression.hpp>
#include <iresearch/utils/containers/fixed.hpp>
#include <iresearch/utils/memory_arena.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <limits>
#include <memory>
#include <span>
#include <vector>

#include "connector/column_id.h"
#include "connector/file_manifest.h"
#include "search/store_version.h"

namespace sdb::search {

inline constexpr Tick kAllApplied = std::numeric_limits<Tick>::max();

inline constexpr uint32_t kPieceTierBits = 3;
inline constexpr uint32_t kPieceFanIn = uint32_t{1} << kPieceTierBits;

constexpr uint64_t OwnRowsId(uint64_t generation) noexcept {
  return std::numeric_limits<uint64_t>::max() - generation;
}

template<typename Patches>
void MergePatches(Patches& patches, std::span<const irs::FieldPatch> added,
                  irs::Parallel parallel = irs::Serial) {
  for (const auto& [field, patch] : added) {
    const auto it = absl::c_lower_bound(
      patches, field, [](const irs::FieldPatch& entry, irs::field_id id) {
        return entry.field < id;
      });
    if (it != patches.end() && it->field == field) {
      it->patch = irs::ColumnPatch::Merge(it->patch.get(), *patch, parallel);
    } else {
      patches.insert(
        it, {
              .field = field,
              .patch = irs::ColumnPatch::Merge(nullptr, *patch, parallel),
            });
    }
  }
}
void SlicePatches(std::span<const irs::FieldPatch> patches, uint64_t first,
                  uint64_t end, std::vector<irs::FieldPatch>& out);

struct LoggedSegment {
  uint64_t Id() const noexcept { return files.Id(); }

  irs::SegmentFiles files;
  irs::doc_id_t rows = 0;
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
  std::vector<std::shared_ptr<const irs::compression::Compressed>>;

struct SegmentDelta {
  uint64_t segment = 0;
  std::shared_ptr<const irs::DocumentMask> deleted;
  std::vector<irs::FieldPatch> patches;
  std::shared_ptr<const irs::DocumentMask> patched;
  StagedValues staged;
};

struct StoreDelta {
  std::vector<uint64_t> drop;
  uint64_t drop_memory = 0;
  std::vector<LoggedSegment> add;
  std::vector<LoggedRows> rows;
  std::vector<SegmentDelta> segments;
  std::vector<SegmentDelta> pieces;
  std::shared_ptr<const FileManifest> manifest;
};

bool Empty(const StoreDelta& delta) noexcept;

struct SegmentPatch {
  uint64_t segment = 0;
  std::vector<irs::FieldPatch> fields;
  bool same_rows = false;
  std::vector<std::shared_ptr<const irs::DocumentMask>> rows;
  StagedValues staged;
  std::shared_ptr<const irs::SegmentPatches> merged;
};

void UniteRows(SegmentPatch& patch);

void AddSegmentPatch(std::vector<SegmentPatch>& patches, uint64_t segment,
                     irs::field_id field, const duckdb::LogicalType& type,
                     std::span<const uint64_t> rows,
                     const duckdb::Vector& values);

class SegmentPatchBuilder {
 public:
  struct Column {
    irs::field_id field = 0;
    duckdb::LogicalType type;
  };

  explicit SegmentPatchBuilder(std::vector<Column> columns,
                               irs::MemoryBudget& session)
    : _columns{std::move(columns)}, _arena{session} {}

  void Add(uint64_t segment, std::span<const uint64_t> rows,
           absl::FunctionRef<duckdb::Vector(size_t column)> values);
  bool Empty() const noexcept { return _segments.empty(); }
  std::vector<SegmentPatch> Finish() &&;

 private:
  struct Segment {
    uint64_t segment = 0;
    irs::containers::Fixed<irs::ColumnPatch::Builder> columns;
  };

  std::vector<Column> _columns;
  irs::OwnedArena _arena;
  irs::ArenaAppender<Segment*> _segments{_arena};
  size_t _last = 0;
};

irs::DocumentMask PatchedDocs(const SegmentPatch& patch);
void MergeSegmentPatches(std::vector<SegmentPatch>& into,
                         std::vector<SegmentPatch>&& added);
void CarrySegmentPatches(std::vector<SegmentPatch>& patches, uint64_t source,
                         std::span<const irs::DocMap> maps);

struct StoreRead {
  std::shared_ptr<const StoreVersion> state;
  std::unique_ptr<const StoreVersion> own;

  const StoreVersion& Version() const noexcept { return own ? *own : *state; }
};

size_t VersionBytes(const StoreVersion& state) noexcept;
std::vector<SegmentPatch> ResolvePatches(const StoreVersion& state,
                                         std::vector<SegmentPatch>&& patches);

struct OwnWrites {
  const duckdb::ColumnDataCollection* rows = nullptr;
  uint64_t rows_id = OwnRowsId(0);
  std::span<const irs::field_id> row_columns;
  std::span<const irs::WrittenSegment> segments;
  std::span<const std::shared_ptr<const irs::DocRemoval>> removals;
  std::span<const SegmentPatch> patches;
};

inline bool HasOwn(const OwnWrites& own) noexcept {
  return !own.removals.empty() || !own.segments.empty() ||
         !own.patches.empty() || (own.rows && own.rows->Count() != 0);
}

struct StoreCommit {
  irs::WrittenSegment piece;
  std::vector<irs::WrittenSegment> segments;
  std::vector<std::shared_ptr<const irs::DocRemoval>> removals;
  std::vector<SegmentPatch> patches;
  std::shared_ptr<const FileManifest> manifest;
};

[[noreturn]] void ThrowConcurrentUpdate();

class LiveSegments {
 public:
  struct Segment {
    const irs::SegmentView* segment = nullptr;
    const irs::DocumentMask* removed = nullptr;
  };

  LiveSegments(
    std::shared_ptr<const StoreVersion> state,
    std::span<const std::shared_ptr<const irs::DocRemoval>> removals);

  const std::shared_ptr<const StoreVersion>& State() const noexcept {
    return _state;
  }
  std::span<const Segment> Segments() const noexcept { return _segments; }
  const Segment* Find(uint64_t id) const noexcept;
  const irs::DocumentMask* Removed(uint64_t id) const noexcept;

 private:
  struct Removal {
    uint64_t id = 0;
    const irs::DocumentMask* docs = nullptr;
  };

  std::shared_ptr<const StoreVersion> _state;
  irs::OwnedArena _arena;
  std::span<Removal> _removed;
  std::span<Segment> _segments;
};

std::shared_ptr<StoreEntry> PieceEntry(irs::WrittenSegment piece,
                                       uint64_t first);

}  // namespace sdb::search
