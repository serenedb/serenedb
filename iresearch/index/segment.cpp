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

#include "iresearch/index/segment.hpp"

#include <absl/algorithm/container.h>

#include <duckdb/common/exception.hpp>
#include <duckdb/common/fault_points.hpp>
#include <duckdb/common/path.hpp>
#include <duckdb/parallel/task_scheduler.hpp>
#include <utility>
#include <vector>

#include "iresearch/index/segment_writer.hpp"
#include "iresearch/utils/group_commit.hpp"
#include "iresearch/utils/log.hpp"

namespace irs {
namespace {

struct SyncFiles {
  duckdb::FileSystem* fs;
  duckdb::vector<std::string> paths;
};

void SyncBatch(GroupCommit<SyncFiles>::Batch batch) {
  std::vector<SyncFiles> by_fs;
  for (const auto* files : batch) {
    auto it = absl::c_find_if(
      by_fs, [&](const SyncFiles& same) { return same.fs == files->fs; });
    if (it == by_fs.end()) {
      it = by_fs.insert(by_fs.end(), SyncFiles{.fs = files->fs});
    }
    it->paths.insert(it->paths.end(), files->paths.begin(), files->paths.end());
  }
  for (const auto& [fs, paths] : by_fs) {
    fs->SyncFiles(paths);
  }
}

GroupCommit<SyncFiles>& FlushSyncs() {
  static GroupCommit<SyncFiles> syncs;
  return syncs;
}

void CompactFiles(duckdb::FileSystem& fs, std::string_view root,
                  std::string_view name, uint8_t kinds) {
  duckdb::vector<std::string> paths;
  for (const auto& file : SegmentFileNames(name, kinds)) {
    paths.push_back(fs.JoinPath(root, file));
  }
  if (paths.empty()) {
    return;
  }
  try {
    SDB_IF_FAILURE("IndexWriter::CompactOutOfMemory") {
      throw duckdb::OutOfMemoryException("intentional debug error");
    }
    fs.Compact(paths);
  } catch (const duckdb::OutOfMemoryException& e) {
    SDB_DEBUG(IRESEARCH, "Keeping segment '", name,
              "' in blocks: ", duckdb::ErrorData{e}.RawMessage());
  }
}

}  // namespace

SegmentDirectory::SegmentDirectory(duckdb::DatabaseInstance& db,
                                   duckdb::FileSystem& fs, std::string root,
                                   std::shared_ptr<ReleasedSegments> released,
                                   bool pack)
  : _db{db},
    _fs{fs},
    _root{std::move(root)},
    _released{std::move(released)},
    _remote{duckdb::Path::IsRemote(_root)},
    _pack{pack} {}

std::shared_ptr<const Segment> OpenWritten(
  std::shared_ptr<const SegmentDirectory> directory, FileTracker& tracker,
  uint64_t id, doc_id_t docs, std::unique_ptr<const SegmentColumns> columns,
  IndexInputs index, KeptPart kept) {
  const auto written = tracker.Kinds();
  SegmentFiles files{
    .columns = id, .index = id, .kinds = written, .sizes = tracker.Files()};
  std::shared_ptr<const Segment::ColumnsPart> columns_part;
  std::shared_ptr<const Segment::IndexPart> index_part;
  if (kept.from) {
    const auto& base = kept.from->Files();
    const bool keep_columns = kept.part == SegmentPart::Columns;
    const auto mask = keep_columns ? kColumnFiles : kIndexFiles;
    SDB_ASSERT((written & mask) == 0);
    if (keep_columns) {
      files.columns = base.columns;
      columns_part = kept.from->_columns;
    } else {
      files.index = base.index;
      index_part = kept.from->_index;
    }
    files.kinds |= base.kinds & mask;
    for (size_t kind = 0; kind != kFileKinds; ++kind) {
      if ((mask & (1U << kind)) != 0) {
        files.sizes[kind] = base.sizes[kind];
      }
    }
  }
  const auto hold = [&](uint8_t kinds) {
    return std::make_shared<const SegmentFileHold>(directory, id,
                                                   written & kinds);
  };
  const bool pack = directory->Pack();
  if (pack) {
    columns.reset();
    index = {};
    CompactFiles(directory->Fs(), directory->Root(), tracker.Name(), written);
  }
  if (!columns_part) {
    columns_part =
      pack ? std::make_shared<const Segment::ColumnsPart>(hold(kColumnFiles))
           : std::make_shared<const Segment::ColumnsPart>(hold(kColumnFiles),
                                                          std::move(columns));
  }
  if (!index_part) {
    index_part =
      pack ? std::make_shared<const Segment::IndexPart>(hold(kIndexFiles))
           : std::make_shared<const Segment::IndexPart>(
               hold(kIndexFiles),
               std::make_unique<const SegmentIndex>(
                 directory->Db(), std::move(index), &directory->Hnsw()));
  }
  std::shared_ptr<const Segment> segment{
    new Segment{std::move(columns_part), std::move(index_part), docs, files,
                SegmentBytes(files.sizes)}};
  tracker.Disown();
  if (pack) {
    segment->Columns();
    segment->Index();
  }
  return segment;
}

void SyncSegments(std::span<const WrittenSegment> segments) {
  if (segments.empty()) {
    return;
  }
  const auto& directory = segments.front().segment->Directory();
  SyncFiles files{.fs = &directory.Fs()};
  for (const auto& [segment, deleted] : segments) {
    for (const auto& name : SegmentFileNames(segment->Files())) {
      files.paths.push_back(directory.Fs().JoinPath(directory.Root(), name));
    }
  }
  duckdb::TaskScheduler::BlockingScope blocking;
  FlushSyncs().Submit(files, SyncBatch);
}

SegmentFileHold::SegmentFileHold(
  std::shared_ptr<const SegmentDirectory> directory, uint64_t number,
  uint8_t kinds)
  : _directory{std::move(directory)}, _number{number}, _kinds{kinds} {
  if (const auto& released = _directory->Released()) {
    released->Acquire();
  }
}

SegmentFileHold::~SegmentFileHold() {
  if (const auto& released = _directory->Released()) {
    released->Release(FileName(_number), _kinds);
  }
}

Segment::Segment(std::shared_ptr<const ColumnsPart> columns,
                 std::shared_ptr<const IndexPart> index, doc_id_t docs,
                 SegmentFiles files, uint64_t bytes)
  : _columns{std::move(columns)},
    _index{std::move(index)},
    _files{files},
    _bytes{bytes},
    _docs{docs} {}

Segment::Segment(std::shared_ptr<const SegmentDirectory> directory,
                 doc_id_t docs, SegmentFiles files)
  : Segment{
      std::make_shared<const ColumnsPart>(
        std::make_shared<const SegmentFileHold>(directory, files.columns,
                                                files.kinds & kColumnFiles)),
      std::make_shared<const IndexPart>(std::make_shared<const SegmentFileHold>(
        std::move(directory), files.index, files.kinds & kIndexFiles)),
      docs, files, SegmentBytes(files.sizes)} {}

Segment::Segment(uint64_t id, doc_id_t docs, uint64_t bytes,
                 std::unique_ptr<const SegmentColumns> columns,
                 std::unique_ptr<const SegmentIndex> index)
  : Segment{std::make_shared<const ColumnsPart>(nullptr, std::move(columns)),
            std::make_shared<const IndexPart>(nullptr, std::move(index)), docs,
            SegmentFiles{.columns = id, .index = id}, bytes} {}

Segment::~Segment() = default;

std::shared_ptr<const Segment> Segment::Reopened() const {
  SDB_ASSERT(!InMemory());
  return std::shared_ptr<const Segment>{new Segment{
    std::make_shared<const ColumnsPart>(_columns->Hold()),
    std::make_shared<const IndexPart>(_index->Hold()), _docs, _files, _bytes}};
}

const SegmentColumns& Segment::Columns() const {
  return _columns->Get([&] {
    const auto& directory = Directory();
    return std::make_unique<const SegmentColumns>(
      directory.Db(), directory.Fs(), directory.Root(),
      FileName(_files.columns), _files.sizes[KindIndex(kColFile)],
      duckdb::MappedFileAccess::RANDOM);
  });
}

const SegmentIndex& Segment::Index() const {
  return _index->Get([&] {
    const auto& directory = Directory();
    return std::make_unique<const SegmentIndex>(
      directory.Db(), directory.Fs(), directory.Root(), FileName(_files.index),
      _files.sizes, &directory.Hnsw());
  });
}

const TermReader* Segment::Field(field_id field, DictRef dict) const {
  for (const auto* reader : Fields(field)) {
    if (reader->meta().dict == dict) {
      return reader;
    }
  }
  return nullptr;
}

}  // namespace irs
