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
    SDB_IF_FAILURE("Segment::CompactOutOfMemory") {
      throw duckdb::OutOfMemoryException("intentional debug error");
    }
    fs.Compact(paths);
  } catch (const duckdb::OutOfMemoryException& e) {
    SDB_DEBUG(IRESEARCH, "Keeping segment '", name,
              "' in blocks: ", duckdb::ErrorData{e}.RawMessage());
  }
}

std::shared_ptr<const SegmentColumns> OpenColumns(
  const SegmentDirectory& directory, const SegmentFiles& files,
  std::string_view meta) {
  return std::make_shared<const SegmentColumns>(
    directory.Db(), directory.Fs(), directory.Root(), FileName(files.columns),
    files.Size(kColFile), meta, duckdb::MappedFileAccess::RANDOM);
}

std::shared_ptr<const SegmentIndex> OpenIndex(const SegmentDirectory& directory,
                                              const SegmentFiles& files,
                                              std::string_view meta) {
  return std::make_shared<const SegmentIndex>(
    directory.Db(), directory.Fs(), directory.Root(), FileName(files.index),
    files.sizes, meta, directory.Hnsw());
}

}  // namespace

std::shared_ptr<const Segment> OpenWritten(
  std::shared_ptr<const SegmentDirectory> directory, FileTracker& tracker,
  uint64_t id, doc_id_t docs, std::shared_ptr<const SegmentColumns> columns,
  IndexInputs index, KeptPart kept) {
  SegmentFiles files{
    .id = id,
    .columns = id,
    .index = id,
    .kinds = tracker.Kinds(),
    .sizes = tracker.Files(),
  };
  auto& meta = tracker.Meta();
  const bool keep_columns = kept.from && kept.part == SegmentPart::Columns;
  const bool keep_index = kept.from && kept.part == SegmentPart::Index;
  SegmentMetaView written_meta{.columns = meta.columns, .index = meta.index};
  SegmentRecord base_record;
  if (kept.from) {
    const auto& base = kept.from->Files();
    const auto mask = keep_columns ? kColumnFiles : kIndexFiles;
    SDB_ASSERT((files.kinds & mask) == 0);
    if ((base.parts & (keep_columns ? kColumnsPart : kIndexPart)) != 0) {
      base_record = kept.from->ReadRecord();
    }
    if (keep_columns) {
      files.columns = base.columns;
      files.columns_version = base.columns_version;
      written_meta.columns = base_record.meta.columns;
    } else {
      files.index = base.index;
      files.index_version = base.index_version;
      written_meta.index = base_record.meta.index;
    }
    files.kinds |= base.kinds & mask;
    for (size_t kind = 0; kind != kFileKinds; ++kind) {
      if ((mask & (1U << kind)) != 0) {
        files.sizes[kind] = base.sizes[kind];
      }
    }
  }
  files.parts =
    static_cast<uint8_t>((written_meta.columns.empty() ? 0 : kColumnsPart) |
                         (written_meta.index.empty() ? 0 : kIndexPart));
  SDB_ASSERT((PartsWithFiles(files.kinds) & ~files.parts) == 0);
  WriteSegment(tracker, files, written_meta);
  const auto written = tracker.Kinds();
  files.kinds |= kSegFile;
  files.sizes[KindIndex(kSegFile)] = tracker.Files()[KindIndex(kSegFile)];
  const auto hold = [&](uint8_t kinds) {
    return std::make_shared<const SegmentFileHold>(directory, id,
                                                   written & kinds);
  };
  const bool pack = directory->Pack();
  if (pack) {
    columns.reset();
    index = {};
    CompactFiles(directory->Fs(), directory->Root(), tracker.Name(), written);
    if (!keep_columns) {
      columns = OpenColumns(*directory, files, meta.columns);
    }
  }
  auto segment = std::make_shared<const Segment>(
    Segment::Private{}, hold(kSegFile),
    keep_columns ? kept.from->_columns
                 : Segment::ColumnsPart{hold(kColumnFiles), std::move(columns)},
    keep_index
      ? kept.from->_index
      : Segment::IndexPart{hold(kIndexFiles),
                           pack ? OpenIndex(*directory, files, meta.index)
                                : std::make_shared<const SegmentIndex>(
                                    directory->Db(), std::move(index),
                                    directory->Hnsw())},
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
    for (const auto& name : SegmentFileNames(segment->Files())) {
      files.paths.push_back(directory.Fs().JoinPath(directory.Root(), name));
    }
  }
  duckdb::TaskScheduler::BlockingScope blocking;
  FlushSyncs().Submit(files, SyncBatch);
}

Segment::Segment(std::shared_ptr<const SegmentDirectory> directory,
                 doc_id_t docs, SegmentFiles files)
  : Segment{Private{},
            std::make_shared<const SegmentFileHold>(directory, files.id,
                                                    files.kinds & kSegFile),
            ColumnsPart{std::make_shared<const SegmentFileHold>(
              directory, files.columns, files.kinds & kColumnFiles)},
            IndexPart{std::make_shared<const SegmentFileHold>(
              std::move(directory), files.index, files.kinds & kIndexFiles)},
            docs,
            files,
            SegmentBytes(files.sizes)} {}

Segment::Segment(uint64_t id, doc_id_t docs, uint64_t bytes,
                 std::shared_ptr<const SegmentColumns> columns,
                 std::shared_ptr<const SegmentIndex> index)
  : Segment{Private{},
            nullptr,
            ColumnsPart{nullptr, std::move(columns)},
            IndexPart{nullptr, std::move(index)},
            docs,
            SegmentFiles{.id = id, .columns = id, .index = id},
            bytes} {}

std::shared_ptr<const Segment> Segment::Reopen() const {
  SDB_ASSERT(!InMemory());
  return std::make_shared<const Segment>(
    Private{}, _hold, ColumnsPart{_columns.Hold()}, IndexPart{_index.Hold()},
    _docs, _files, _bytes);
}

SegmentRecord Segment::ReadRecord() const {
  return ReadSegment(Directory(), _files);
}

const SegmentColumns& Segment::Columns() const {
  return _columns.Get([&] {
    if ((_files.parts & kColumnsPart) == 0) {
      return OpenColumns(Directory(), _files, {});
    }
    return OpenColumns(Directory(), _files, ReadRecord().meta.columns);
  });
}

const SegmentIndex& Segment::Index() const {
  return _index.Get([&] {
    if ((_files.parts & kIndexPart) == 0) {
      return OpenIndex(Directory(), _files, {});
    }
    return OpenIndex(Directory(), _files, ReadRecord().meta.index);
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
