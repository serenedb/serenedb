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

#include <memory>
#include <optional>
#include <span>
#include <string>
#include <utility>

#include "iresearch/formats/column/segment_columns.hpp"
#include "iresearch/formats/index/segment_index.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/segment_directory.hpp"
#include "iresearch/index/segment_meta.hpp"
#include "iresearch/utils/blocking_once.hpp"

namespace irs {

template<typename Reader>
class LazyPart {
 public:
  explicit LazyPart(std::shared_ptr<const SegmentFileHold> hold,
                    std::shared_ptr<const Reader> reader = nullptr,
                    std::optional<std::string> meta = std::nullopt) noexcept
    : _hold{std::move(hold)},
      _reader{std::move(reader)},
      _meta{std::move(meta)} {
    if (_reader) {
      _meta.reset();
      _once.Call([] {});
    }
  }
  LazyPart(const LazyPart& other) noexcept
    : LazyPart{other._hold, other.Opened() ? other._reader : nullptr} {}
  LazyPart(LazyPart&& other) noexcept
    : LazyPart{std::move(other._hold),
               other.Opened() ? std::move(other._reader) : nullptr,
               std::move(other._meta)} {}
  LazyPart& operator=(const LazyPart&) = delete;

  const std::shared_ptr<const SegmentFileHold>& Hold() const noexcept {
    return _hold;
  }
  bool Opened() const noexcept { return _once.Done(); }

  template<typename Open>
  const Reader& Get(Open&& open) const {
    _once.Call(
      [&] { _reader = std::forward<Open>(open)(std::exchange(_meta, {})); });
    return *_reader;
  }

 private:
  std::shared_ptr<const SegmentFileHold> _hold;
  mutable BlockingOnce _once;
  mutable std::shared_ptr<const Reader> _reader;
  mutable std::optional<std::string> _meta;
};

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
  using ColumnsPart = LazyPart<SegmentColumns>;
  using IndexPart = LazyPart<SegmentIndex>;

  Segment(std::shared_ptr<const SegmentDirectory> directory, doc_id_t docs,
          SegmentRecord record);
  Segment(std::shared_ptr<const SegmentDirectory> directory, doc_id_t docs,
          const SegmentFiles& files);
  Segment(uint64_t id, doc_id_t docs, uint64_t bytes,
          std::shared_ptr<const SegmentColumns> columns,
          std::shared_ptr<const SegmentIndex> index);
  Segment(Private, std::shared_ptr<const SegmentFileHold> hold,
          ColumnsPart columns, IndexPart index, doc_id_t docs,
          SegmentFiles files, uint64_t bytes) noexcept
    : _hold{std::move(hold)},
      _columns{std::move(columns)},
      _index{std::move(index)},
      _files{files},
      _bytes{bytes},
      _docs{docs} {}
  Segment(const Segment&) = delete;
  Segment& operator=(const Segment&) = delete;

  std::shared_ptr<const Segment> Reopen() const;

  uint64_t Id() const noexcept { return _files.id; }
  doc_id_t Docs() const noexcept { return _docs; }
  const SegmentFiles& Files() const noexcept { return _files; }
  uint64_t Bytes() const noexcept { return _bytes; }
  bool InMemory() const noexcept { return !_hold; }
  const SegmentDirectory& Directory() const noexcept {
    return *_hold->Directory();
  }
  SegmentMeta ReadMeta() const;

  const SegmentColumns& Columns() const;
  const SegmentIndex& Index() const;
  bool ColumnsOpened() const noexcept { return _columns.Opened(); }
  bool IndexOpened() const noexcept { return _index.Opened(); }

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

  std::string PartMeta(SegmentPart part) const;

  std::shared_ptr<const SegmentFileHold> _hold;
  ColumnsPart _columns;
  IndexPart _index;
  SegmentFiles _files;
  uint64_t _bytes;
  doc_id_t _docs;
  mutable BlockingOnce _read;
  mutable SegmentMeta _unread;
};

std::shared_ptr<const Segment> OpenWritten(
  std::shared_ptr<const SegmentDirectory> directory, FileTracker& tracker,
  uint64_t id, doc_id_t docs, std::shared_ptr<const SegmentColumns> columns,
  IndexInputs index, KeptPart kept);

}  // namespace irs
