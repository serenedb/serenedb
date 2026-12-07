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
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/parallel/task_scheduler.hpp>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/formats/format_utils.hpp"
#include "iresearch/index/segment_writer.hpp"
#include "iresearch/index/storage_versions.hpp"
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
  SegmentFiles files{
    .id = id,
    .columns = id,
    .index = id,
    .kinds = tracker.Kinds(),
    .sizes = tracker.Files(),
  };
  const bool keep_columns = kept.from && kept.part == SegmentPart::Columns;
  const bool keep_index = kept.from && kept.part == SegmentPart::Index;
  const Segment::State* base = nullptr;
  IndexMeta kept_index;
  if (kept.from) {
    SDB_ASSERT(kept.from->Version() == BuildVersions().written);
    base = &kept.from->Load();
    const auto mask = keep_columns ? kColumnFiles : kIndexFiles;
    SDB_ASSERT((files.kinds & mask) == 0);
    if (keep_index) {
      kept_index = kept.from->ReadMeta().index;
    }
    if (keep_columns) {
      files.columns = base->files.columns;
    } else {
      files.index = base->files.index;
    }
    files.kinds |= base->files.kinds & mask;
    for (size_t kind = 0; kind != kFileKinds; ++kind) {
      if ((mask & (1U << kind)) != 0) {
        files.sizes[kind] = base->files.sizes[kind];
      }
    }
  }
  const auto& columns_part = keep_columns ? kept.from->Columns() : *columns;
  const auto& index_part = keep_index ? kept_index : index.meta;
  const auto bytes =
    WriteSegment(tracker, files, [&](duckdb::BinarySerializer& out) {
      WriteSegmentColumns(out, columns_part.Meta());
      WriteSegmentIndex(out, index_part);
    });
  const auto written = tracker.Kinds();
  files.kinds |= kSegFile;
  files.sizes[KindIndex(kSegFile)] = tracker.Files()[KindIndex(kSegFile)];
  const auto hold = [&](uint8_t kinds) {
    return std::make_shared<const SegmentFileHold>(directory, id,
                                                   written & kinds, id);
  };
  Segment::State state{
    .files = files,
    .bytes = SegmentBytes(files.sizes),
    .columns_hold = keep_columns ? base->columns_hold : hold(kColumnFiles),
    .index_hold = keep_index ? base->index_hold : hold(kIndexFiles),
  };
  std::shared_ptr<const SegmentColumns> columns_reader;
  std::shared_ptr<const SegmentIndex> index_reader;
  if (keep_columns) {
    columns_reader = kept.from->_columns.Share();
  }
  if (keep_index) {
    index_reader = kept.from->_index.Share();
    if (!index_reader) {
      state.index_meta = std::move(kept_index);
    }
  }
  const bool pack = directory->Pack();
  if (pack) {
    columns.reset();
    index = {};
    CompactFiles(directory->Fs(), directory->Root(), tracker.Name(), written);
    auto meta = ParseSegmentMeta(directory->Db(), id, bytes);
    if (!keep_columns) {
      state.columns_meta = std::move(meta.columns);
    }
    if (!keep_index) {
      state.index_meta = std::move(meta.index);
    }
  } else {
    if (!keep_columns) {
      columns_reader = std::move(columns);
    }
    if (!keep_index) {
      index_reader = std::make_shared<const SegmentIndex>(
        directory->Db(), std::move(index), directory->Hnsw());
    }
  }
  auto segment = std::make_shared<const Segment>(
    Segment::Private{}, hold(kSegFile), std::move(state),
    std::move(columns_reader), std::move(index_reader), id, docs,
    BuildVersions().written);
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

Segment::Segment(std::shared_ptr<const SegmentDirectory> directory, uint64_t id,
                 doc_id_t docs, duckdb::StorageVersion version)
  : _hold{std::make_shared<const SegmentFileHold>(std::move(directory), id,
                                                  kSegFile | kListedFiles, id)},
    _id{id},
    _docs{docs},
    _version{version} {}

Segment::Segment(uint64_t id, doc_id_t docs, uint64_t bytes,
                 std::shared_ptr<const SegmentColumns> columns,
                 std::shared_ptr<const SegmentIndex> index)
  : Segment{Private{},
            nullptr,
            State{
              .files = {.id = id, .columns = id, .index = id},
              .bytes = bytes,
            },
            std::move(columns),
            std::move(index),
            id,
            docs,
            BuildVersions().written} {}

Segment::Segment(Private, std::shared_ptr<const SegmentFileHold> hold,
                 State state, std::shared_ptr<const SegmentColumns> columns,
                 std::shared_ptr<const SegmentIndex> index, uint64_t id,
                 doc_id_t docs, duckdb::StorageVersion version)
  : _hold{std::move(hold)}, _id{id}, _docs{docs}, _version{version} {
  _state.Get([&] { return std::move(state); });
  if (columns) {
    _columns.Get([&] { return std::move(columns); });
  }
  if (index) {
    _index.Get([&] { return std::move(index); });
  }
}

std::shared_ptr<const Segment> Segment::Reopen() const {
  SDB_ASSERT(!InMemory());
  const auto& state = Load();
  return std::make_shared<const Segment>(Private{}, _hold,
                                         State{
                                           .files = state.files,
                                           .bytes = state.bytes,
                                           .columns_hold = state.columns_hold,
                                           .index_hold = state.index_hold,
                                         },
                                         nullptr, nullptr, _id, _docs,
                                         _version);
}

SegmentMeta Segment::ReadMeta() const {
  const auto& directory = Directory();
  return ReadSegment(directory.Db(), directory.Fs(), directory.Root(), _id,
                     _version);
}

const Segment::State& Segment::Load() const {
  return _state.Get([&] {
    auto meta = ReadMeta();
    const auto& files = meta.files;
    const auto hold = [&](uint64_t number, uint8_t kinds) {
      return std::make_shared<const SegmentFileHold>(
        _hold->Directory(), number, static_cast<uint8_t>(files.kinds & kinds),
        _id);
    };
    State state{
      .files = files,
      .bytes = SegmentBytes(files.sizes),
      .columns_hold = hold(files.columns, kColumnFiles),
      .index_hold = hold(files.index, kIndexFiles),
      .columns_meta = std::move(meta.columns),
      .index_meta = std::move(meta.index),
    };
    _hold->Narrow(kSegFile);
    return state;
  });
}

const SegmentColumns& Segment::Columns() const {
  return *_columns.Get([&] {
    const auto& state = Load();
    auto meta = std::exchange(state.columns_meta, std::nullopt);
    if (!meta) {
      meta = ReadMeta().columns;
    }
    const auto& directory = Directory();
    return std::make_shared<const SegmentColumns>(
      directory.Db(), directory.Fs(), directory.Root(),
      FileName(state.files.columns), state.files.Size(kColFile),
      std::move(*meta), duckdb::MappedFileAccess::RANDOM);
  });
}

const SegmentIndex& Segment::Index() const {
  return *_index.Get([&] {
    const auto& state = Load();
    auto meta = std::exchange(state.index_meta, std::nullopt);
    if (!meta) {
      meta = ReadMeta().index;
    }
    const auto& directory = Directory();
    return std::make_shared<const SegmentIndex>(
      directory.Db(), directory.Fs(), directory.Root(),
      FileName(state.files.index), state.files.sizes, std::move(*meta),
      directory.Hnsw());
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
