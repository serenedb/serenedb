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

#include <duckdb/common/file_system.hpp>
#include <duckdb/main/database.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/formats/column/segment_columns.hpp"
#include "iresearch/formats/hnsw/hnsw_bases.hpp"
#include "iresearch/formats/index/segment_index.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/store/storage.hpp"
#include "iresearch/utils/blocking_once.hpp"

namespace irs {

class SegmentDirectory {
 public:
  SegmentDirectory(duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
                   std::string root, std::shared_ptr<ReleasedSegments> released,
                   bool pack);
  SegmentDirectory(const SegmentDirectory&) = delete;
  SegmentDirectory& operator=(const SegmentDirectory&) = delete;

  duckdb::DatabaseInstance& Db() const noexcept { return _db; }
  duckdb::FileSystem& Fs() const noexcept { return _fs; }
  std::string_view Root() const noexcept { return _root; }
  bool Remote() const noexcept { return _remote; }
  bool Pack() const noexcept { return _pack; }
  HnswBases& Hnsw() const noexcept { return _hnsw; }
  const std::shared_ptr<ReleasedSegments>& Released() const noexcept {
    return _released;
  }

 private:
  duckdb::DatabaseInstance& _db;
  duckdb::FileSystem& _fs;
  std::string _root;
  std::shared_ptr<ReleasedSegments> _released;
  mutable HnswBases _hnsw;
  bool _remote;
  bool _pack;
};

class SegmentFileHold {
 public:
  SegmentFileHold(std::shared_ptr<const SegmentDirectory> directory,
                  uint64_t number, uint8_t kinds);
  SegmentFileHold(const SegmentFileHold&) = delete;
  SegmentFileHold& operator=(const SegmentFileHold&) = delete;
  ~SegmentFileHold();

  const std::shared_ptr<const SegmentDirectory>& Directory() const noexcept {
    return _directory;
  }

 private:
  std::shared_ptr<const SegmentDirectory> _directory;
  uint64_t _number;
  uint8_t _kinds;
};

template<typename Reader>
class LazyPart {
 public:
  explicit LazyPart(std::shared_ptr<const SegmentFileHold> hold) noexcept
    : _hold{std::move(hold)} {}
  LazyPart(std::shared_ptr<const SegmentFileHold> hold,
           std::unique_ptr<const Reader> reader)
    : _hold{std::move(hold)}, _reader{std::move(reader)} {
    _once.Call([] {});
  }
  LazyPart(const LazyPart&) = delete;
  LazyPart& operator=(const LazyPart&) = delete;

  const std::shared_ptr<const SegmentFileHold>& Hold() const noexcept {
    return _hold;
  }
  bool Opened() const noexcept { return _once.Done(); }

  template<typename Open>
  const Reader& Get(Open&& open) const {
    _once.Call([&] { _reader = std::forward<Open>(open)(); });
    return *_reader;
  }

 private:
  std::shared_ptr<const SegmentFileHold> _hold;
  mutable BlockingOnce _once;
  mutable std::unique_ptr<const Reader> _reader;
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
 public:
  Segment(std::shared_ptr<const SegmentDirectory> directory, doc_id_t docs,
          SegmentFiles files);
  Segment(uint64_t id, doc_id_t docs, uint64_t bytes,
          std::unique_ptr<const SegmentColumns> columns,
          std::unique_ptr<const SegmentIndex> index);
  Segment(const Segment&) = delete;
  Segment& operator=(const Segment&) = delete;
  ~Segment();

  std::shared_ptr<const Segment> Reopened() const;

  uint64_t Id() const noexcept { return _files.Id(); }
  doc_id_t Docs() const noexcept { return _docs; }
  const SegmentFiles& Files() const noexcept { return _files; }
  uint64_t Bytes() const noexcept { return _bytes; }
  bool InMemory() const noexcept { return _columns->Hold() == nullptr; }
  const SegmentDirectory& Directory() const noexcept {
    return *_columns->Hold()->Directory();
  }

  const SegmentColumns& Columns() const;
  const SegmentIndex& Index() const;
  bool ColumnsOpened() const noexcept { return _columns->Opened(); }
  bool IndexOpened() const noexcept { return _index->Opened(); }

  const ColumnReader* Column(field_id field) const {
    return Columns().Column(field);
  }
  std::span<const field_id> FieldIds() const { return Index().FieldIds(); }
  std::span<const TermReader* const> Fields(field_id field) const {
    return Index().Fields(field);
  }
  const TermReader* Field(field_id field, DictRef dict = {}) const;
  const AnnIndex* Ann(field_id field) const { return Index().Ann(field); }

 private:
  using ColumnsPart = LazyPart<SegmentColumns>;
  using IndexPart = LazyPart<SegmentIndex>;

  friend std::shared_ptr<const Segment> OpenWritten(
    std::shared_ptr<const SegmentDirectory> directory, FileTracker& tracker,
    uint64_t id, doc_id_t docs, std::unique_ptr<const SegmentColumns> columns,
    IndexInputs index, KeptPart kept);

  Segment(std::shared_ptr<const ColumnsPart> columns,
          std::shared_ptr<const IndexPart> index, doc_id_t docs,
          SegmentFiles files, uint64_t bytes);

  std::shared_ptr<const ColumnsPart> _columns;
  std::shared_ptr<const IndexPart> _index;
  SegmentFiles _files;
  uint64_t _bytes;
  doc_id_t _docs;
};

std::shared_ptr<const Segment> OpenWritten(
  std::shared_ptr<const SegmentDirectory> directory, FileTracker& tracker,
  uint64_t id, doc_id_t docs, std::unique_ptr<const SegmentColumns> columns,
  IndexInputs index, KeptPart kept);

}  // namespace irs
