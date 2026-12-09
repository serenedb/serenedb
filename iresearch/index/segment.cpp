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
#include <duckdb/parallel/task_scheduler.hpp>
#include <utility>
#include <vector>

#include "iresearch/index/segment_writer.hpp"
#include "iresearch/utils/group_commit.hpp"
#include "iresearch/utils/log.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {
namespace {

struct SyncFiles {
  duckdb::FileSystem* fs;
  duckdb::vector<std::string> paths;
};

void SyncBatch(GroupCommit<SyncFiles>::Batch batch) {
  for (auto first = batch.begin(); first != batch.end(); ++first) {
    auto* fs = (*first)->fs;
    bool synced = false;
    for (auto seen = batch.begin(); seen != first && !synced; ++seen) {
      synced = (*seen)->fs == fs;
    }
    if (synced) {
      continue;
    }
    duckdb::vector<std::string> paths;
    for (auto files = first; files != batch.end(); ++files) {
      if ((*files)->fs == fs) {
        paths.append_range((*files)->paths);
      }
    }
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
  for (const auto& file : SegmentFileNames(name, kinds, GlobalAccount())) {
    paths.push_back(fs.JoinPath(root, file.AsView()));
  }
  if (paths.empty()) {
    return;
  }
  try {
    SDB_IF_FAILURE("Segment::CompactOutOfMemory") {
      throw duckdb::OutOfMemoryException("intentional debug error");
    }
    fs.Compact(paths);
  } catch (const duckdb::OutOfMemoryException& e) {
    SDB_DEBUG(IRESEARCH, "Keeping segment '", name,
              "' in blocks: ", duckdb::ErrorData{e}.RawMessage());
  }
}

}  // namespace

std::shared_ptr<const Segment> OpenWritten(
  TrackedAllocator<> alloc, std::shared_ptr<const SegmentDirectory> directory,
  FileTracker& tracker, uint64_t id, doc_id_t docs,
  std::shared_ptr<const SegmentColumns> columns, IndexInputs index,
  KeptPart kept) {
  const auto written = tracker.Kinds();
  SegmentFiles files{
    .columns = id,
    .index = id,
    .kinds = written,
    .sizes = tracker.Files(),
  };
  const bool keep_columns = kept.from && kept.part == SegmentPart::Columns;
  const bool keep_index = kept.from && kept.part == SegmentPart::Index;
  if (kept.from) {
    const auto& base = kept.from->Files();
    const auto mask = keep_columns ? kColumnFiles : kIndexFiles;
    SDB_ASSERT((written & mask) == 0);
    if (keep_columns) {
      files.columns = base.columns;
      files.columns_version = base.columns_version;
    } else {
      files.index = base.index;
      files.index_version = base.index_version;
    }
    files.kinds |= base.kinds & mask;
    for (size_t kind = 0; kind != kFileKinds; ++kind) {
      if ((mask & (1U << kind)) != 0) {
        files.sizes[kind] = base.sizes[kind];
      }
    }
  }
  const TrackedAllocator<> account{alloc.Budget().Account()};
  const auto hold = [&](uint8_t kinds) {
    return MakeTrackedShared<const SegmentFileHold>(account, directory, id,
                                                    written & kinds);
  };
  const bool pack = directory->Pack();
  if (pack) {
    columns.reset();
    index = IndexInputs{.footer = IdxFooter{account}};
    CompactFiles(directory->Fs(), directory->Root(), tracker.Name(), written);
  }
  auto segment = MakeTrackedShared<const Segment>(
    account, Segment::Private{},
    keep_columns ? kept.from->_columns
                 : Segment::ColumnsPart{hold(kColumnFiles), std::move(columns)},
    keep_index
      ? kept.from->_index
      : Segment::IndexPart{hold(kIndexFiles),
                           pack ? nullptr
                                : MakeTrackedShared<const SegmentIndex>(
                                    account, account, directory->Db(),
                                    std::move(index), directory->Hnsw())},
    docs, files, SegmentBytes(files.sizes));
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
    for (const auto& name :
         SegmentFileNames(segment->Files(), GlobalAccount())) {
      files.paths.push_back(
        directory.Fs().JoinPath(directory.Root(), name.AsView()));
    }
  }
  duckdb::TaskScheduler::BlockingScope blocking;
  FlushSyncs().Submit(files, SyncBatch);
}

Segment::Segment(std::shared_ptr<const SegmentDirectory> directory,
                 doc_id_t docs, SegmentFiles files)
  : Segment{
      Private{},
      ColumnsPart{MakeTrackedShared<const SegmentFileHold>(
        GlobalAccount(), directory, files.columns, files.kinds & kColumnFiles)},
      IndexPart{MakeTrackedShared<const SegmentFileHold>(
        GlobalAccount(), std::move(directory), files.index,
        files.kinds & kIndexFiles)},
      docs,
      files,
      SegmentBytes(files.sizes)} {}

Segment::Segment(uint64_t id, doc_id_t docs, uint64_t bytes,
                 std::shared_ptr<const SegmentColumns> columns,
                 std::shared_ptr<const SegmentIndex> index)
  : Segment{Private{},
            ColumnsPart{nullptr, std::move(columns)},
            IndexPart{nullptr, std::move(index)},
            docs,
            SegmentFiles{.columns = id, .index = id},
            bytes} {}

std::shared_ptr<const Segment> Segment::Reopen() const {
  SDB_ASSERT(!InMemory());
  return MakeTrackedShared<const Segment>(
    GlobalAccount(), Private{}, ColumnsPart{_columns.Hold()},
    IndexPart{_index.Hold()}, _docs, _files, _bytes);
}

const SegmentColumns& Segment::Columns() const {
  return _columns.Get([&] {
    const auto& directory = Directory();
    return MakeTrackedShared<const SegmentColumns>(
      GlobalAccount(), directory.Db(), directory.Fs(), directory.Root(),
      FileName(_files.columns), _files.sizes[KindIndex(kColFile)],
      duckdb::MappedFileAccess::RANDOM);
  });
}

const SegmentIndex& Segment::Index() const {
  return _index.Get([&] {
    const auto& directory = Directory();
    const auto account = directory.Hnsw().Account();
    return MakeTrackedShared<const SegmentIndex>(
      account, account, directory.Db(), directory.Fs(), directory.Root(),
      FileName(_files.index), _files.sizes, directory.Hnsw());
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
