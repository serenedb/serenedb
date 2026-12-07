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
#include <span>
#include <utility>
#include <vector>

#include "iresearch/index/file_names.hpp"
#include "iresearch/index/segment_directory.hpp"
#include "iresearch/index/segment_meta.hpp"
#include "iresearch/index/segment_reader.hpp"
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
  using FileHolds = std::vector<std::shared_ptr<const SegmentFileHold>>;

  Segment(std::shared_ptr<const SegmentDirectory> directory, doc_id_t docs,
          const SegmentFiles& files, duckdb::StorageVersion version);
  Segment(uint64_t id, doc_id_t docs, uint64_t bytes,
          std::shared_ptr<const SegmentReader> reader);
  Segment(Private, FileHolds holds, const SegmentFiles& files, uint64_t bytes,
          doc_id_t docs, duckdb::StorageVersion version) noexcept
    : _holds{std::move(holds)},
      _files{files},
      _bytes{bytes},
      _docs{docs},
      _version{version} {}
  Segment(const Segment&) = delete;
  Segment& operator=(const Segment&) = delete;

  std::shared_ptr<const Segment> Reopen() const;

  uint64_t Id() const noexcept { return _files.id; }
  doc_id_t Docs() const noexcept { return _docs; }
  duckdb::StorageVersion Version() const noexcept { return _version; }
  const SegmentFiles& Files() const noexcept { return _files; }
  uint64_t Bytes() const noexcept { return _bytes; }
  bool InMemory() const noexcept { return _holds.empty(); }
  const SegmentDirectory& Directory() const noexcept {
    return *_holds.front()->Directory();
  }

  const SegmentReader& Reader() const;
  bool Opened() const noexcept { return _reader.Done(); }
  const SegmentReader& Columns() const { return Reader(); }
  const SegmentReader& Index() const { return Reader(); }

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
    uint64_t id, doc_id_t docs, std::shared_ptr<SegmentReader> columns,
    IndexInputs index, KeptPart kept);

  FileHolds _holds;
  SegmentFiles _files;
  uint64_t _bytes;
  doc_id_t _docs;
  duckdb::StorageVersion _version;
  Lazy<std::shared_ptr<const SegmentReader>> _reader;
};

std::shared_ptr<const Segment> OpenWritten(
  std::shared_ptr<const SegmentDirectory> directory, FileTracker& tracker,
  uint64_t id, doc_id_t docs, std::shared_ptr<SegmentReader> columns,
  IndexInputs index, KeptPart kept);

}  // namespace irs
