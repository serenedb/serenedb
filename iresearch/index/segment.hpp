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
#include <span>
#include <utility>
#include <vector>

#include "iresearch/formats/column/segment_columns.hpp"
#include "iresearch/formats/index/segment_index.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/segment_directory.hpp"
#include "iresearch/utils/blocking_once.hpp"

namespace irs {

template<typename Reader>
class LazyPart {
 public:
  explicit LazyPart(std::shared_ptr<const SegmentFileHold> hold,
                    std::shared_ptr<const Reader> reader = nullptr) noexcept
    : _hold{std::move(hold)}, _reader{std::move(reader)} {
    if (_reader) {
      _once.Call([] {});
    }
  }
  LazyPart(const LazyPart& other) noexcept
    : LazyPart{other._hold, other.Opened() ? other._reader : nullptr} {}
  LazyPart& operator=(const LazyPart&) = delete;

  const std::shared_ptr<const SegmentFileHold>& Hold() const noexcept {
    return _hold;
  }
  bool Opened() const noexcept { return _once.Done(); }
  std::shared_ptr<const Reader> OpenedReader() const noexcept {
    return Opened() ? _reader : nullptr;
  }

  template<typename Open>
  const Reader& Get(Open&& open) const {
    _once.Call([&] { _reader = std::forward<Open>(open)(); });
    return *_reader;
  }

 private:
  std::shared_ptr<const SegmentFileHold> _hold;
  mutable BlockingOnce _once;
  mutable std::shared_ptr<const Reader> _reader;
};

class SharedInput {
 public:
  template<typename Open>
  duckdb::shared_ptr<duckdb::InputFile> Get(Open&& open) const {
    _once.Call([&] { _file = std::forward<Open>(open)(); });
    return _file;
  }

 private:
  mutable BlockingOnce _once;
  mutable duckdb::shared_ptr<duckdb::InputFile> _file;
};

enum class SegmentPart : uint8_t {
  Columns,
  Index,
  Both,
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
  using AttachedHolds = std::vector<std::shared_ptr<const SegmentFileHold>>;

  Segment(std::shared_ptr<const SegmentDirectory> directory, doc_id_t docs,
          SegmentFiles files);
  Segment(uint64_t id, doc_id_t docs, uint64_t bytes,
          std::shared_ptr<const SegmentColumns> columns,
          std::shared_ptr<const SegmentIndex> index);
  Segment(Private, ColumnsPart columns, IndexPart index, AttachedHolds attached,
          doc_id_t docs, SegmentFiles files, uint64_t bytes) noexcept
    : _columns{std::move(columns)},
      _index{std::move(index)},
      _attached{std::move(attached)},
      _input{SharesPartFile(files) ? std::make_shared<const SharedInput>()
                                   : nullptr},
      _files{std::move(files)},
      _bytes{bytes},
      _docs{docs} {}
  Segment(const Segment&) = delete;
  Segment& operator=(const Segment&) = delete;

  std::shared_ptr<const Segment> Reopen() const;

  uint64_t Id() const noexcept { return _files.Id(); }
  doc_id_t Docs() const noexcept { return _docs; }
  const SegmentFiles& Files() const noexcept { return _files; }
  uint64_t Bytes() const noexcept { return _bytes; }
  bool InMemory() const noexcept { return !_columns.Hold(); }
  const SegmentDirectory& Directory() const noexcept {
    return *_columns.Hold()->Directory();
  }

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
  struct Holds {
    std::shared_ptr<const SegmentFileHold> columns;
    std::shared_ptr<const SegmentFileHold> index;
    AttachedHolds attached;
  };

  static Holds HoldsOf(std::shared_ptr<const SegmentDirectory> directory,
                       const SegmentFiles& files);
  Segment(Holds holds, doc_id_t docs, SegmentFiles files);

  friend std::shared_ptr<const Segment> OpenWritten(
    std::shared_ptr<const SegmentDirectory> directory, FileTracker& tracker,
    uint64_t id, doc_id_t docs, std::shared_ptr<const SegmentColumns> columns,
    IndexInputs index, KeptPart kept);

  duckdb::shared_ptr<duckdb::InputFile> OpenPartFile(uint64_t number) const;
  std::shared_ptr<const SegmentIndex> OpenIndex() const;

  ColumnsPart _columns;
  IndexPart _index;
  AttachedHolds _attached;
  std::shared_ptr<const SharedInput> _input;
  SegmentFiles _files;
  uint64_t _bytes;
  doc_id_t _docs;
};

std::shared_ptr<const Segment> OpenWritten(
  std::shared_ptr<const SegmentDirectory> directory, FileTracker& tracker,
  uint64_t id, doc_id_t docs, std::shared_ptr<const SegmentColumns> columns,
  IndexInputs index, KeptPart kept);

}  // namespace irs
