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

#include <duckdb_versions/storage_version.hpp>
#include <memory>
#include <optional>
#include <span>
#include <utility>

#include "iresearch/formats/column/segment_columns.hpp"
#include "iresearch/formats/index/segment_index.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/segment_directory.hpp"
#include "iresearch/index/segment_meta.hpp"
#include "iresearch/utils/lazy.hpp"

namespace irs {

enum class SegmentPart : uint8_t {
  Columns,
  Index,
};

class Segment;

struct KeptPart {
  const Segment* from = nullptr;
  SegmentPart part = SegmentPart::Columns;
};

class Segment {
  struct Private {
    explicit Private() = default;
  };

 public:
  struct State {
    SegmentFiles files;
    uint64_t bytes = 0;
    std::shared_ptr<const SegmentFileHold> columns_hold;
    std::shared_ptr<const SegmentFileHold> index_hold;
    mutable std::optional<ColumnsMeta> columns_meta;
    mutable std::optional<IndexMeta> index_meta;
  };

  Segment(std::shared_ptr<const SegmentDirectory> directory, uint64_t id,
          doc_id_t docs, duckdb::StorageVersion version);
  Segment(uint64_t id, doc_id_t docs, uint64_t bytes,
          std::shared_ptr<const SegmentColumns> columns,
          std::shared_ptr<const SegmentIndex> index);
  Segment(Private, std::shared_ptr<const SegmentFileHold> hold, State state,
          std::shared_ptr<const SegmentColumns> columns,
          std::shared_ptr<const SegmentIndex> index, uint64_t id, doc_id_t docs,
          duckdb::StorageVersion version);
  Segment(const Segment&) = delete;
  Segment& operator=(const Segment&) = delete;

  std::shared_ptr<const Segment> Reopen() const;

  uint64_t Id() const noexcept { return _id; }
  doc_id_t Docs() const noexcept { return _docs; }
  duckdb::StorageVersion Version() const noexcept { return _version; }
  const SegmentFiles& Files() const { return Load().files; }
  const SegmentFiles* ListedFiles() const noexcept {
    const auto* state = _state.TryGet();
    return state ? &state->files : nullptr;
  }
  uint64_t Bytes() const { return Load().bytes; }
  bool InMemory() const noexcept { return !_hold; }
  const SegmentDirectory& Directory() const noexcept {
    return *_hold->Directory();
  }

  const SegmentColumns& Columns() const;
  const SegmentIndex& Index() const;
  bool ColumnsOpened() const noexcept { return _columns.Done(); }
  bool IndexOpened() const noexcept { return _index.Done(); }

  const ColumnReader* Column(field_id field) const {
    return Columns().Column(field);
  }
  std::span<const field_id> FieldIds() const { return Index().FieldIds(); }
  std::span<const TermReader* const> Fields(field_id field) const {
    return Index().Fields(field);
  }
  const TermReader* Field(field_id field, DictRef dict = {}) const;
  const HnswIndex* Hnsw(field_id field) const { return Index().Hnsw(field); }
  const CentroidsTree* Centroids(field_id field) const {
    return Index().Centroids(field);
  }

 private:
  friend std::shared_ptr<const Segment> OpenWritten(
    std::shared_ptr<const SegmentDirectory> directory, FileTracker& tracker,
    uint64_t id, doc_id_t docs, std::shared_ptr<const SegmentColumns> columns,
    IndexInputs index, KeptPart kept);

  const State& Load() const;
  SegmentMeta ReadMeta() const;

  std::shared_ptr<const SegmentFileHold> _hold;
  Lazy<State> _state;
  Lazy<std::shared_ptr<const SegmentColumns>> _columns;
  Lazy<std::shared_ptr<const SegmentIndex>> _index;
  uint64_t _id;
  doc_id_t _docs;
  duckdb::StorageVersion _version;
};

std::shared_ptr<const Segment> OpenWritten(
  std::shared_ptr<const SegmentDirectory> directory, FileTracker& tracker,
  uint64_t id, doc_id_t docs, std::shared_ptr<const SegmentColumns> columns,
  IndexInputs index, KeptPart kept);

}  // namespace irs
