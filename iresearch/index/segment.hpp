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
  explicit LazyPart(std::shared_ptr<const Reader> reader = nullptr) noexcept
    : _reader{std::move(reader)} {
    if (_reader) {
      _once.Call([] {});
    }
  }
  LazyPart(const LazyPart&) = delete;
  LazyPart& operator=(const LazyPart&) = delete;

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
  mutable BlockingOnce _once;
  mutable std::shared_ptr<const Reader> _reader;
};

using SegmentFileHolds = std::vector<std::shared_ptr<const SegmentFileHold>>;

class Segment {
  struct Private {
    explicit Private() = default;
  };

 public:
  Segment(std::shared_ptr<const SegmentDirectory> directory, doc_id_t docs,
          SegmentFiles files);
  Segment(uint64_t id, doc_id_t docs, uint64_t bytes,
          std::shared_ptr<const SegmentColumns> columns,
          std::shared_ptr<const SegmentIndex> index);
  Segment(Private, std::shared_ptr<const SegmentDirectory> directory,
          SegmentFileHolds holds, doc_id_t docs, SegmentFiles files,
          uint64_t bytes, std::shared_ptr<const SegmentColumns> columns,
          std::shared_ptr<const SegmentIndex> index) noexcept
    : _directory{std::move(directory)},
      _holds{std::move(holds)},
      _columns{std::move(columns)},
      _index{std::move(index)},
      _files{std::move(files)},
      _bytes{bytes},
      _docs{docs} {}
  Segment(const Segment&) = delete;
  Segment& operator=(const Segment&) = delete;

  std::shared_ptr<const Segment> Reopen() const;
  std::shared_ptr<const Segment> WithFiles(SegmentFiles files) const;

  uint64_t Id() const noexcept { return _files.Id(); }
  doc_id_t Docs() const noexcept { return _docs; }
  const SegmentFiles& Files() const noexcept { return _files; }
  uint64_t Bytes() const noexcept { return _bytes; }
  bool InMemory() const noexcept { return !_directory; }
  const SegmentDirectory& Directory() const noexcept { return *_directory; }
  const std::shared_ptr<const SegmentDirectory>& DirectoryPtr() const noexcept {
    return _directory;
  }
  const SegmentFileHolds& Holds() const noexcept { return _holds; }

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
    doc_id_t docs, const Segment* base);

  static SegmentFileHolds HoldsOf(
    const std::shared_ptr<const SegmentDirectory>& directory,
    const SegmentFiles& files);

  std::shared_ptr<const SegmentColumns> OpenColumns() const;
  std::shared_ptr<const SegmentIndex> OpenIndex() const;

  std::shared_ptr<const SegmentDirectory> _directory;
  SegmentFileHolds _holds;
  LazyPart<SegmentColumns> _columns;
  LazyPart<SegmentIndex> _index;
  SegmentFiles _files;
  uint64_t _bytes;
  doc_id_t _docs;
};

std::shared_ptr<const Segment> OpenWritten(
  std::shared_ptr<const SegmentDirectory> directory, FileTracker& tracker,
  doc_id_t docs, const Segment* base);

}  // namespace irs
