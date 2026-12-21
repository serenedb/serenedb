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

#include <absl/container/btree_map.h>

#include <cstdint>
#include <iresearch/catalog/catalog.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/formats/column/column_patch.hpp>
#include <iresearch/index/document_mask.hpp>
#include <iresearch/index/segment.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include "connector/column_id.h"
#include "search/store_commit.h"

namespace sdb::search {

class Store;
struct ReplayVersion;

struct SharedPiece {
  size_t chunks = 0;
  std::shared_ptr<irs::WrittenSegment> written;
};

struct RecoveryShares {
  irs::containers::FlatHashSet<const duckdb::DataChunk*> cuts;
  irs::containers::FlatHashMap<const duckdb::DataChunk*, SharedPiece> pieces;
};

class StoreReplay {
 public:
  struct Segment {
    LoggedSegment logged;
    std::shared_ptr<const irs::DocumentMask> base;
    irs::DocumentMaskBuilder deleted;
    std::vector<irs::FieldPatch> patches;
    irs::WrittenSegment opened;
  };

  struct Chunk {
    uint64_t first = 0;
    std::shared_ptr<duckdb::DataChunk> rows;
    std::shared_ptr<const std::vector<connector::ColumnId>> columns;
    irs::DocumentMaskBuilder deleted;
    bool inherited = false;
  };

  struct Piece {
    size_t begin = 0;
    size_t end = 0;
    std::shared_ptr<irs::WrittenSegment> written;
  };

  void Drop(std::span<const uint64_t> segments, uint64_t memory_below);
  void Add(const LoggedSegment& segment);
  void Append(duckdb::Catalog& catalog, uint64_t first,
              std::shared_ptr<const std::vector<connector::ColumnId>> columns,
              std::shared_ptr<duckdb::DataChunk> rows);
  void Delete(uint64_t segment, const irs::DocumentMask& docs);
  void DeleteMemory(uint64_t base, const irs::DocumentMask& docs);
  void Update(uint64_t segment, std::span<const irs::FieldPatch> patches);
  void UpdateMemory(std::span<const irs::FieldPatch> patches);
  void SetManifest(std::shared_ptr<const FileManifest> manifest) {
    _replayed = true;
    _manifest = std::move(manifest);
  }
  std::shared_ptr<const ReplayVersion> Snapshot(uint64_t catalog,
                                                uint64_t table, uint64_t id);
  std::shared_ptr<const ReplayVersion> Version(uint64_t id) const;
  void ForkFrom(std::shared_ptr<const ReplayVersion> version);
  StoreReplay Copy(bool inherit) const;

  bool Replayed() const noexcept { return _replayed; }
  uint64_t Top() const noexcept { return _top; }
  uint64_t MemoryEnd() const noexcept { return _memory_end; }
  const std::shared_ptr<const FileManifest>& Manifest() const noexcept {
    return _manifest;
  }
  const std::shared_ptr<const ReplayVersion>& Origin() const noexcept {
    return _origin;
  }
  const duckdb::DataChunk* SharedEnd() const noexcept;
  duckdb::Catalog& RowsCatalog() const noexcept { return *_catalog; }
  absl::btree_map<uint64_t, Segment>& Segments() noexcept { return _segments; }
  std::vector<Piece>& Cut(
    const irs::containers::FlatHashSet<const duckdb::DataChunk*>& cuts);
  std::vector<Piece>& Pieces() noexcept { return _pieces; }
  std::span<Chunk> Chunks(const Piece& piece) noexcept {
    return std::span{_chunks}.subspan(piece.begin, piece.end - piece.begin);
  }
  std::vector<std::shared_ptr<StoreEntry>> Entries(const Store& store) &&;

 private:
  Segment& Find(uint64_t id);
  void SealMasks();
  void CutRun(size_t begin, size_t end, bool shared);

  absl::btree_map<uint64_t, Segment> _segments;
  std::vector<Chunk> _chunks;
  std::vector<irs::FieldPatch> _memory_patches;
  std::vector<Piece> _pieces;
  std::shared_ptr<const FileManifest> _manifest;
  std::shared_ptr<const ReplayVersion> _origin;
  std::shared_ptr<const ReplayVersion> _latest;
  absl::btree_map<uint64_t, std::shared_ptr<const ReplayVersion>> _versions;
  duckdb::Catalog* _catalog = nullptr;
  uint64_t _memory_end = 0;
  uint64_t _top = 0;
  uint64_t _sequence = 0;
  bool _replayed = false;
  bool _changed = true;
};

struct ReplayVersion {
  uint64_t catalog = 0;
  uint64_t table = 0;
  uint64_t sequence = 0;
  StoreReplay state;
};

}  // namespace sdb::search
