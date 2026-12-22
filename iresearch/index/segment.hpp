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

#include <absl/functional/function_ref.h>

#include <array>
#include <iresearch/storage/versions/storage_version.hpp>
#include <memory>
#include <span>
#include <utility>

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

struct SegmentEntry {
  uint64_t Id() const noexcept { return files.id; }

  SegmentFiles files;
  uint32_t rows = 0;
  duckdb::StorageVersion version = duckdb::StorageVersion::INVALID;
};

class Segment {
  struct Private {
    explicit Private() = default;
  };

 public:
  using Parts = std::array<SegmentPartRefs*, kFileParts.size()>;

  Segment(const std::shared_ptr<const SegmentDirectory>& directory,
          const SegmentEntry& entry);
  Segment(uint64_t id, uint32_t docs, uint64_t bytes,
          std::shared_ptr<const SegmentReader>&& reader);
  Segment(Private, std::shared_ptr<const SegmentDirectory> directory,
          const Parts& parts, const SegmentEntry& entry,
          uint64_t bytes) noexcept
    : _directory{std::move(directory)},
      _parts{parts},
      _entry{entry},
      _bytes{bytes} {}
  Segment(const Segment&) = delete;
  Segment& operator=(const Segment&) = delete;
  ~Segment();

  std::shared_ptr<const Segment> Reopen() const;

  uint64_t Id() const noexcept { return _entry.Id(); }
  uint32_t Docs() const noexcept { return _entry.rows; }
  const SegmentFiles& Files() const noexcept { return _entry.files; }
  const SegmentEntry& Entry() const noexcept { return _entry; }
  uint64_t Bytes() const noexcept { return _bytes; }
  bool InMemory() const noexcept { return !_directory; }
  const SegmentDirectory& Directory() const noexcept { return *_directory; }

  const SegmentReader& Reader() const;
  bool Opened() const noexcept { return _reader.Done(); }

  const ColumnReader* Column(field_id field) const {
    return Reader().Column(field);
  }
  const irs::FieldIds& FieldIds() const { return Reader().FieldIds(); }
  std::span<const TermReader* const> Fields(field_id field) const {
    return Reader().Fields(field);
  }
  const TermReader* Field(field_id field, DictRef dict = {}) const;
  bool PrefetchField(field_id field) const {
    return Reader().PrefetchField(field);
  }
  bool PrefetchPaths(field_id root, bytes_view prefix) const;
  field_id PathField(field_id root, bytes_view path) const;
  void VisitPathFields(
    field_id root, bytes_view prefix,
    absl::FunctionRef<void(field_id field, bytes_view path)> visit) const;
  bstring PathKeyOf(field_id field) const;
  const HnswIndex* Hnsw(field_id field) const { return Reader().Hnsw(field); }
  const CentroidsTree* Centroids(field_id field) const {
    return Reader().Centroids(field);
  }

 private:
  friend std::shared_ptr<const Segment> OpenWritten(
    const std::shared_ptr<const SegmentDirectory>& directory,
    FileTracker& tracker, uint64_t id, uint32_t docs,
    std::shared_ptr<SegmentReader>&& columns, IndexInputs index, KeptPart kept);

  std::shared_ptr<const SegmentDirectory> _directory;
  Parts _parts;
  SegmentEntry _entry;
  uint64_t _bytes;
  Lazy<std::shared_ptr<const SegmentReader>> _reader;
};

std::shared_ptr<const Segment> OpenWritten(
  const std::shared_ptr<const SegmentDirectory>& directory,
  FileTracker& tracker, uint64_t id, uint32_t docs,
  std::shared_ptr<SegmentReader>&& columns, IndexInputs index, KeptPart kept);

}  // namespace irs
