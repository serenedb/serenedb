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
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/formats/format_utils.hpp"
#include "iresearch/formats/hnsw/hnsw_bases.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/store/storage.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/blocking_once.hpp"

namespace irs {

class SegmentDirectory {
 public:
  SegmentDirectory(duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
                   std::string root, std::shared_ptr<ReleasedSegments> released,
                   std::shared_ptr<HnswBases> hnsw, bool pack)
    : _db{db},
      _fs{fs},
      _root{std::move(root)},
      _released{std::move(released)},
      _hnsw{std::move(hnsw)},
      _pack{pack} {
    SDB_ASSERT(_hnsw);
  }
  SegmentDirectory(const SegmentDirectory&) = delete;
  SegmentDirectory& operator=(const SegmentDirectory&) = delete;

  duckdb::DatabaseInstance& Db() const noexcept { return _db; }
  duckdb::FileSystem& Fs() const noexcept { return _fs; }
  std::string_view Root() const noexcept { return _root; }
  bool Pack() const noexcept { return _pack; }
  HnswBases& Hnsw() const noexcept { return *_hnsw; }
  const std::shared_ptr<ReleasedSegments>& Released() const noexcept {
    return _released;
  }

 private:
  duckdb::DatabaseInstance& _db;
  duckdb::FileSystem& _fs;
  std::string _root;
  std::shared_ptr<ReleasedSegments> _released;
  std::shared_ptr<HnswBases> _hnsw;
  bool _pack;
};

class SegmentFileHold {
 public:
  SegmentFileHold(std::shared_ptr<const SegmentDirectory> directory,
                  uint64_t id, SegmentFile file);
  SegmentFileHold(const SegmentFileHold&) = delete;
  SegmentFileHold& operator=(const SegmentFileHold&) = delete;
  ~SegmentFileHold();

  const std::shared_ptr<const SegmentDirectory>& Directory() const noexcept {
    return _directory;
  }
  const SegmentFile& File() const noexcept { return _file; }
  std::string Name() const { return FileName(_id, _file.number); }
  const duckdb::shared_ptr<duckdb::InputFile>& Input() const;
  const format_utils::SegmentFileMeta& Meta() const;

 private:
  void Open() const;

  std::shared_ptr<const SegmentDirectory> _directory;
  uint64_t _id;
  SegmentFile _file;
  mutable BlockingOnce _once;
  mutable duckdb::shared_ptr<duckdb::InputFile> _input;
  mutable format_utils::SegmentFileMeta _meta;
};

}  // namespace irs
