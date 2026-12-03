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

}  // namespace

std::shared_ptr<const Segment> OpenWritten(
  std::shared_ptr<const SegmentDirectory> directory, FileTracker& tracker,
  uint64_t id, doc_id_t docs, std::shared_ptr<const SegmentColumns> columns,
  IndexInputs index, KeptPart kept) {
  const auto version = directory->Versions().written;
  SegmentFiles files{
    .id = id,
    .columns = id,
    .index = id,
    .version = version,
    .columns_version = version,
    .index_version = version,
    .kinds = tracker.Kinds(),
    .sizes = tracker.Files(),
  };
  auto& meta = tracker.Meta();
  const bool keep_columns = kept.from && kept.part == SegmentPart::Columns;
  const bool keep_index = kept.from && kept.part == SegmentPart::Index;
  if (kept.from) {
    auto base = kept.from->ReadRecord();
    const auto mask = keep_columns ? kColumnFiles : kIndexFiles;
    SDB_ASSERT((files.kinds & mask) == 0);
    if (keep_columns) {
      files.columns = base.files.columns;
      files.columns_version = base.files.columns_version;
      meta.columns = std::move(base.meta.columns);
    } else {
      files.index = base.files.index;
      files.index_version = base.files.index_version;
      meta.index = std::move(base.meta.index);
    }
    files.kinds |= base.files.kinds & mask;
    for (size_t kind = 0; kind != kFileKinds; ++kind) {
      if ((mask & (1U << kind)) != 0) {
        files.sizes[kind] = base.files.sizes[kind];
      }
    }
  }
  WriteSegment(tracker, files, meta);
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
  }
  const auto opened = [&](std::string& part) {
    return pack ? std::optional{std::move(part)} : std::nullopt;
  };
  auto segment = std::make_shared<const Segment>(
    Segment::Private{}, hold(kSegFile),
    keep_columns ? kept.from->_columns
                 : Segment::ColumnsPart{hold(kColumnFiles), std::move(columns),
                                        opened(meta.columns)},
    keep_index ? kept.from->_index
               : Segment::IndexPart{hold(kIndexFiles),
                                    pack ? nullptr
                                         : std::make_shared<const SegmentIndex>(
                                             directory->Db(), std::move(index),
                                             directory->Hnsw()),
                                    opened(meta.index)},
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
                 doc_id_t docs, SegmentRecord record)
  : Segment{Private{},
            std::make_shared<const SegmentFileHold>(
              directory, record.files.id, record.files.kinds & kSegFile),
            ColumnsPart{std::make_shared<const SegmentFileHold>(
                          directory, record.files.columns,
                          record.files.kinds & kColumnFiles),
                        nullptr, std::move(record.meta.columns)},
            IndexPart{std::make_shared<const SegmentFileHold>(
                        std::move(directory), record.files.index,
                        record.files.kinds & kIndexFiles),
                      nullptr, std::move(record.meta.index)},
            docs,
            record.files,
            SegmentBytes(record.files.sizes)} {}

Segment::Segment(std::shared_ptr<const SegmentDirectory> directory,
                 doc_id_t docs, uint64_t id, uint64_t size)
  : Segment{
      Private{},
      std::make_shared<const SegmentFileHold>(directory, id, kSegFile),
      ColumnsPart{std::make_shared<const SegmentFileHold>(directory, id, 0)},
      IndexPart{
        std::make_shared<const SegmentFileHold>(std::move(directory), id, 0)},
      docs,
      SegFileOnly(id, size),
      size} {
  SDB_ASSERT(!Directory().Released());
}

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
  return ReadSegment(Directory(), Id(), _files.sizes[KindIndex(kSegFile)]);
}

const SegmentColumns& Segment::Columns() const {
  return _columns.Get([&](std::optional<std::string> meta) {
    const auto* files = &_files;
    SegmentRecord record;
    if (!meta) {
      record = ReadRecord();
      files = &record.files;
      meta = std::move(record.meta.columns);
    }
    const auto& directory = Directory();
    return std::make_shared<const SegmentColumns>(
      directory.Db(), directory.Fs(), directory.Root(),
      FileName(files->columns), files->sizes[KindIndex(kColFile)], *meta,
      duckdb::MappedFileAccess::RANDOM);
  });
}

const SegmentIndex& Segment::Index() const {
  return _index.Get([&](std::optional<std::string> meta) {
    const auto* files = &_files;
    SegmentRecord record;
    if (!meta) {
      record = ReadRecord();
      files = &record.files;
      meta = std::move(record.meta.index);
    }
    const auto& directory = Directory();
    return std::make_shared<const SegmentIndex>(
      directory.Db(), directory.Fs(), directory.Root(), FileName(files->index),
      files->sizes, *meta, directory.Hnsw());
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
