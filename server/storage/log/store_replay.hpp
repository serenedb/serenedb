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
#include <memory>
#include <span>
#include <string>
#include <vector>

#include "iresearch/formats/column/patch.hpp"
#include "iresearch/index/docs_mask/document_mask.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/segment/segment.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/catalog/column_id.hpp"
#include "server/storage/store_commit.hpp"

namespace sdb::search {

class Store;

class StoreReplay {
 public:
  struct Segment {
    irs::SegmentEntry logged;
    RowRuns runs;
    irs::DocumentMaskBuilder deleted;
    std::vector<irs::FieldPatch> patches;
    irs::WrittenSegment opened;
  };

  struct Chunk {
    uint64_t first = 0;
    std::unique_ptr<duckdb::DataChunk> rows;
    std::shared_ptr<const std::vector<connector::ColumnId>> columns;
    irs::DocumentMaskBuilder deleted;
  };

  struct Piece {
    size_t begin = 0;
    size_t end = 0;
    irs::WrittenSegment written;
  };

  void KeepInsertionOrder(uint64_t place);
  void ForgetInsertionOrder() noexcept {
    _replayed = true;
    _insertion_order = false;
    _first_place = 0;
  }
  void StartPlaces(uint64_t place) noexcept {
    _replayed = true;
    _first_place = place;
  }
  void Drop(std::span<const uint64_t> segments, uint64_t memory_below,
            irs::ChangedFiles& files);
  void Add(const irs::SegmentEntry& segment, RowRuns runs);
  void Append(uint64_t first,
              std::shared_ptr<const std::vector<connector::ColumnId>> columns,
              std::unique_ptr<duckdb::DataChunk> rows);
  void Delete(uint64_t segment, const irs::DocumentMask& docs);
  void DeleteMemory(uint64_t base, const irs::DocumentMask& docs);
  void Update(uint64_t segment, std::span<const irs::FieldPatch> patches);
  void UpdateMemory(std::span<const irs::FieldPatch> patches);
  void SetManifest(std::shared_ptr<const FileManifest> manifest) {
    _replayed = true;
    _manifest = std::move(manifest);
  }

  bool Replayed() const noexcept { return _replayed; }
  bool InsertionOrder() const noexcept { return _insertion_order; }
  uint64_t FirstPlace() const noexcept { return _first_place; }
  uint64_t Top() const noexcept { return _top; }
  uint64_t MemoryEnd() const noexcept;
  uint64_t FileBytes() const noexcept;
  const std::shared_ptr<const FileManifest>& Manifest() const noexcept {
    return _manifest;
  }
  auto& Segments(this auto& self) noexcept { return self._segments; }
  std::vector<Piece>& Cut();
  std::span<Chunk> Chunks(const Piece& piece) noexcept {
    return std::span{_chunks}.subspan(piece.begin, piece.end - piece.begin);
  }
  std::vector<std::shared_ptr<StoreEntry>> Entries(const Store& store,
                                                   const Layout& layout) &&;

 private:
  Segment& Find(uint64_t id);

  absl::btree_map<uint64_t, Segment> _segments;
  std::vector<Chunk> _chunks;
  std::vector<irs::FieldPatch> _memory_patches;
  std::vector<Piece> _pieces;
  std::shared_ptr<const FileManifest> _manifest;
  uint64_t _memory_end = 0;
  uint64_t _first_place = 0;
  uint64_t _top = 0;
  bool _replayed = false;
  bool _insertion_order = false;
};

}  // namespace sdb::search
