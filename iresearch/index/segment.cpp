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

#include "iresearch/formats/format_utils.hpp"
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
  const bool pack = directory->Pack();
  std::shared_ptr<const SegmentIndex> opened_index;
  if (auto* file = tracker.OpenedFile()) {
    tracker.Finish([&](duckdb::BufferedFileWriter& out, uint32_t data_crc32c) {
      return format_utils::WriteSegmentFile(out, data_crc32c, file->Streams(),
                                            file->Metas());
    });
    columns.reset();
    index = {};
    if (!pack && tracker.Kinds() != 0) {
      const auto name = FileName(FileName(id), kPartExt);
      auto input = directory->Fs().OpenInputFile(
        directory->Fs().JoinPath(directory->Root(), name),
        duckdb::MappedFileAccess::RANDOM);
      const auto metas = file->Metas();
      if (!metas[0].empty()) {
        columns =
          OpenColumnsPart(directory->Db(), input, metas[0], file->Streams());
      }
      if (!metas[1].empty()) {
        opened_index = std::make_shared<const SegmentIndex>(
          directory->Db(),
          OpenIndexPart(input, metas[1], file->Streams(), name),
          directory->Hnsw());
      }
    }
  }
  const auto written = tracker.Kinds();
  if (kept.from && kept.part == SegmentPart::Both) {
    SDB_ASSERT((written & ~kIdxPart) == 0);
    auto files = kept.from->Files();
    auto attached = kept.from->_attached;
    if (written != 0) {
      files.attached.push_back(
        {.number = id, .sizes = tracker.Files()[KindIndex(kIdxPart)]});
      attached.push_back(
        std::make_shared<const SegmentFileHold>(directory, id, written));
    }
    if (pack) {
      CompactFiles(directory->Fs(), directory->Root(), tracker.Name(), written);
    }
    std::shared_ptr<const SegmentIndex> composed;
    if (auto base = kept.from->_index.OpenedReader(); base && opened_index) {
      composed = std::make_shared<const SegmentIndex>(
        std::vector{std::move(base), std::move(opened_index)});
    }
    const auto bytes = SegmentBytes(files);
    auto segment = std::make_shared<const Segment>(
      Segment::Private{}, kept.from->_columns,
      written != 0
        ? Segment::IndexPart{kept.from->_index.Hold(), std::move(composed)}
        : kept.from->_index,
      std::move(attached), docs, std::move(files), bytes);
    tracker.Disown();
    if (pack) {
      segment->Columns();
      segment->Index();
    }
    return segment;
  }
  SegmentFiles files{
    .columns = id,
    .index = id,
    .kinds = written,
    .sizes = tracker.Files(),
  };
  const bool keep_columns = kept.from && kept.part == SegmentPart::Columns;
  const bool keep_index = kept.from && kept.part == SegmentPart::Index;
  if (keep_index) {
    files.attached = kept.from->Files().attached;
  }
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
  const auto shared =
    (written & kPartFiles) == kPartFiles
      ? std::make_shared<const SegmentFileHold>(directory, id, written)
      : nullptr;
  const auto hold = [&](uint8_t kinds) {
    return shared ? shared
                  : std::make_shared<const SegmentFileHold>(directory, id,
                                                            written & kinds);
  };
  if (pack) {
    columns.reset();
    index = {};
    CompactFiles(directory->Fs(), directory->Root(), tracker.Name(), written);
  } else if (!opened_index && !tracker.UsesFile()) {
    opened_index = std::make_shared<const SegmentIndex>(
      directory->Db(), std::move(index), directory->Hnsw());
  }
  const auto bytes = SegmentBytes(files);
  auto segment = std::make_shared<const Segment>(
    Segment::Private{},
    keep_columns ? kept.from->_columns
                 : Segment::ColumnsPart{hold(kColumnFiles), std::move(columns)},
    keep_index ? kept.from->_index
               : Segment::IndexPart{hold(kIndexFiles), std::move(opened_index)},
    keep_index ? kept.from->_attached : Segment::AttachedHolds{}, docs,
    std::move(files), bytes);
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

Segment::Holds Segment::HoldsOf(
  std::shared_ptr<const SegmentDirectory> directory,
  const SegmentFiles& files) {
  Holds holds;
  for (const auto& file : files.attached) {
    holds.attached.push_back(std::make_shared<const SegmentFileHold>(
      directory, file.number, kIdxPart));
  }
  if (SharesPartFile(files)) {
    holds.columns = std::make_shared<const SegmentFileHold>(
      std::move(directory), files.columns, files.kinds);
    holds.index = holds.columns;
    return holds;
  }
  holds.columns = std::make_shared<const SegmentFileHold>(
    directory, files.columns, files.kinds & kColumnFiles);
  holds.index = std::make_shared<const SegmentFileHold>(
    std::move(directory), files.index, files.kinds & kIndexFiles);
  return holds;
}

Segment::Segment(Holds holds, doc_id_t docs, SegmentFiles files)
  : Segment{Private{},
            ColumnsPart{std::move(holds.columns)},
            IndexPart{std::move(holds.index)},
            std::move(holds.attached),
            docs,
            files,
            SegmentBytes(files)} {}

Segment::Segment(std::shared_ptr<const SegmentDirectory> directory,
                 doc_id_t docs, SegmentFiles files)
  : Segment{HoldsOf(std::move(directory), files), docs, files} {}

Segment::Segment(uint64_t id, doc_id_t docs, uint64_t bytes,
                 std::shared_ptr<const SegmentColumns> columns,
                 std::shared_ptr<const SegmentIndex> index)
  : Segment{Private{},
            ColumnsPart{nullptr, std::move(columns)},
            IndexPart{nullptr, std::move(index)},
            {},
            docs,
            SegmentFiles{.columns = id, .index = id},
            bytes} {}

std::shared_ptr<const Segment> Segment::Reopen() const {
  SDB_ASSERT(!InMemory());
  return std::make_shared<const Segment>(
    Private{}, ColumnsPart{_columns.Hold()}, IndexPart{_index.Hold()},
    _attached, _docs, _files, _bytes);
}

duckdb::shared_ptr<duckdb::InputFile> Segment::OpenPartFile(
  uint64_t number) const {
  const auto& directory = Directory();
  const auto open = [&] {
    return directory.Fs().OpenInputFile(
      directory.Fs().JoinPath(directory.Root(),
                              FileName(FileName(number), kPartExt)),
      duckdb::MappedFileAccess::RANDOM);
  };
  return _input ? _input->Get(open) : open();
}

const SegmentColumns& Segment::Columns() const {
  return _columns.Get([&] -> std::shared_ptr<const SegmentColumns> {
    const auto& directory = Directory();
    if ((_files.kinds & kColPart) != 0) {
      auto file = OpenPartFile(_files.columns);
      const auto meta = format_utils::ReadSegmentFile(
        *file, FileName(FileName(_files.columns), kPartExt),
        _files.sizes[KindIndex(kColPart)]);
      return OpenColumnsPart(directory.Db(), std::move(file), meta.columns,
                             meta.streams);
    }
    return std::make_shared<const SegmentColumns>(
      directory.Db(), directory.Fs(), directory.Root(),
      FileName(_files.columns), _files.sizes[KindIndex(kColFile)],
      duckdb::MappedFileAccess::RANDOM);
  });
}

std::shared_ptr<const SegmentIndex> Segment::OpenIndex() const {
  const auto& directory = Directory();
  const auto open = [&](uint64_t number,
                        duckdb::shared_ptr<duckdb::InputFile> file,
                        FileSizes sizes) {
    const auto name = FileName(FileName(number), kPartExt);
    const auto meta = format_utils::ReadSegmentFile(*file, name, sizes);
    return std::make_shared<const SegmentIndex>(
      directory.Db(),
      OpenIndexPart(std::move(file), meta.index, meta.streams, name),
      directory.Hnsw());
  };
  std::shared_ptr<const SegmentIndex> base;
  if ((_files.kinds & kIdxPart) != 0) {
    base = open(_files.index, OpenPartFile(_files.index),
                _files.sizes[KindIndex(kIdxPart)]);
  } else {
    base = std::make_shared<const SegmentIndex>(
      directory.Db(), directory.Fs(), directory.Root(), FileName(_files.index),
      _files.sizes, directory.Hnsw());
  }
  if (_files.attached.empty()) {
    return base;
  }
  std::vector<std::shared_ptr<const SegmentIndex>> parts{std::move(base)};
  for (const auto& file : _files.attached) {
    parts.push_back(
      open(file.number,
           directory.Fs().OpenInputFile(
             directory.Fs().JoinPath(directory.Root(),
                                     FileName(FileName(file.number), kPartExt)),
             duckdb::MappedFileAccess::RANDOM),
           file.sizes));
  }
  return std::make_shared<const SegmentIndex>(std::move(parts));
}

const SegmentIndex& Segment::Index() const {
  return _index.Get([&] { return OpenIndex(); });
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
