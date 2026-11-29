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
  IndexInputs index) {
  const SegmentFiles files{.kinds = tracker.Kinds(), .sizes = tracker.Files()};
  if (!directory->Pack()) {
    auto parts = std::make_unique<const SegmentIndex>(
      directory->Db(), directory->Root(), tracker.Name(), std::move(index),
      &directory->Hnsw());
    auto segment =
      std::make_shared<const Segment>(std::move(directory), id, docs, files,
                                      std::move(columns), std::move(parts));
    tracker.Disown();
    return segment;
  }
  columns.reset();
  index = {};
  CompactFiles(directory->Fs(), directory->Root(), tracker.Name(), files.kinds);
  auto segment =
    std::make_shared<const Segment>(std::move(directory), id, docs, files);
  tracker.Disown();
  segment->Columns();
  segment->Index();
  return segment;
}

void SyncSegments(std::span<const WrittenSegment> segments) {
  if (segments.empty()) {
    return;
  }
  const auto& directory = segments.front().segment->Directory();
  SyncFiles files{.fs = &directory.Fs()};
  for (const auto& [segment, deleted] : segments) {
    for (const auto& name :
         SegmentFileNames(FileName(segment->Id()), segment->Files().kinds)) {
      files.paths.push_back(directory.Fs().JoinPath(directory.Root(), name));
    }
  }
  duckdb::TaskScheduler::BlockingScope blocking;
  FlushSyncs().Submit(files, SyncBatch);
}

SegmentFileHold::SegmentFileHold(
  std::shared_ptr<const SegmentDirectory> directory, uint64_t id, uint8_t kinds)
  : _directory{std::move(directory)}, _id{id}, _kinds{kinds} {
  if (const auto& released = _directory->Released()) {
    released->Acquire();
  }
}

SegmentFileHold::~SegmentFileHold() {
  if (const auto& released = _directory->Released()) {
    released->Release(FileName(_id), _kinds);
  }
}

Segment::Segment(std::shared_ptr<const SegmentFileHold> hold, uint64_t id,
                 doc_id_t docs, SegmentFiles files)
  : _hold{std::move(hold)},
    _id{id},
    _bytes{SegmentBytes(files.sizes)},
    _files{files},
    _docs{docs} {}

Segment::Segment(std::shared_ptr<const SegmentDirectory> directory, uint64_t id,
                 doc_id_t docs, SegmentFiles files)
  : Segment{std::make_shared<const SegmentFileHold>(std::move(directory), id,
                                                    files.kinds),
            id, docs, files} {}

Segment::Segment(std::shared_ptr<const SegmentDirectory> directory, uint64_t id,
                 doc_id_t docs, SegmentFiles files,
                 std::unique_ptr<const SegmentColumns> columns,
                 std::unique_ptr<const SegmentIndex> index)
  : Segment{std::move(directory), id, docs, files} {
  _columns = std::move(columns);
  _columns_once.Call([] {});
  _index = std::move(index);
  _index_once.Call([] {});
}

Segment::Segment(uint64_t id, doc_id_t docs, uint64_t bytes,
                 std::unique_ptr<const SegmentColumns> columns,
                 std::unique_ptr<const SegmentIndex> index)
  : _id{id},
    _bytes{bytes},
    _docs{docs},
    _columns{std::move(columns)},
    _index{std::move(index)} {
  _columns_once.Call([] {});
  _index_once.Call([] {});
}

Segment::~Segment() = default;

std::shared_ptr<const Segment> Segment::Reopened() const {
  SDB_ASSERT(_hold);
  return std::shared_ptr<const Segment>{new Segment{_hold, _id, _docs, _files}};
}

const SegmentColumns& Segment::Columns() const {
  _columns_once.Call([&] {
    const auto& directory = Directory();
    _columns = std::make_unique<const SegmentColumns>(
      directory.Db(), directory.Fs(), directory.Root(), FileName(_id),
      _files.sizes[KindIndex(kColFile)], duckdb::MappedFileAccess::RANDOM);
  });
  return *_columns;
}

const SegmentIndex& Segment::Index() const {
  _index_once.Call([&] {
    const auto& directory = Directory();
    _index = std::make_unique<const SegmentIndex>(
      directory.Db(), directory.Fs(), directory.Root(), FileName(_id),
      _files.sizes, &directory.Hnsw());
  });
  return *_index;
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
