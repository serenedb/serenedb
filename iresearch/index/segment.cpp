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

#include <bit>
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

constexpr uint8_t kFileParts[] = {kSegFile, kColumnFiles, kIndexFiles};

uint8_t LowestKind(uint8_t kinds) noexcept {
  return static_cast<uint8_t>(1U << std::countr_zero(kinds));
}

Segment::FileHolds HoldFiles(
  const std::shared_ptr<const SegmentDirectory>& directory,
  const SegmentFiles& files, uint8_t kinds) {
  Segment::FileHolds holds;
  for (const auto part : kFileParts) {
    auto rest = static_cast<uint8_t>(files.kinds & kinds & part);
    while (rest != 0) {
      const auto number = files.Id(LowestKind(rest));
      uint8_t same = 0;
      for (auto left = rest; left != 0; left &= left - 1) {
        if (const auto kind = LowestKind(left); files.Id(kind) == number) {
          same |= kind;
        }
      }
      holds.push_back(
        std::make_shared<const SegmentFileHold>(directory, number, same));
      rest &= static_cast<uint8_t>(~same);
    }
  }
  return holds;
}

std::shared_ptr<const SegmentReader> OpenReader(
  const SegmentDirectory& directory, const SegmentFiles& files,
  SegmentMeta&& meta) {
  return std::make_shared<const SegmentReader>(
    directory.Db(), directory.Fs(), directory.Root(), files, std::move(meta),
    directory.Hnsw());
}

}  // namespace

std::shared_ptr<const Segment> OpenWritten(
  const std::shared_ptr<const SegmentDirectory>& directory,
  FileTracker& tracker, uint64_t id, doc_id_t docs,
  std::shared_ptr<SegmentReader>&& columns, IndexInputs index, KeptPart kept) {
  const bool keep_columns = kept.from && kept.part == SegmentPart::Columns;
  const bool keep_index = kept.from && kept.part == SegmentPart::Index;
  const uint8_t kept_kinds =
    keep_columns ? kColumnFiles : (keep_index ? kIndexFiles : 0);
  SDB_ASSERT(!kept.from || (kept.from->Version() == BuildVersions().written &&
                            (tracker.Kinds() & kept_kinds) == 0));
  IndexMeta kept_index;
  if (keep_index) {
    const auto& from = kept.from->Directory();
    kept_index =
      ReadSegment(from.Db(), from.Fs(), from.Root(), kept.from->Files()).index;
  }
  const auto bytes = WriteSegment(tracker, [&](duckdb::BinarySerializer& out) {
    WriteSegmentColumns(out,
                        (keep_columns ? kept.from->Reader() : *columns).Meta());
    WriteSegmentIndex(out, keep_index ? kept_index : index.meta);
  });
  const auto written = tracker.Kinds();
  auto files = tracker.Written(id);
  if (kept.from) {
    const auto& base = kept.from->Files();
    for (auto left = static_cast<uint8_t>(base.kinds & kept_kinds); left != 0;
         left &= left - 1) {
      const auto kind = LowestKind(left);
      files.Add(kind, base.Id(kind), base.Size(kind));
    }
  }
  std::shared_ptr<const SegmentReader> reader;
  if (directory->Pack() || kept.from) {
    columns.reset();
    index = {};
    if (directory->Pack()) {
      CompactFiles(directory->Fs(), directory->Root(), tracker.Name(), written);
    }
    reader = OpenReader(
      *directory, files,
      ParseSegmentMeta(directory->Db(), files, format_utils::View(bytes)));
  } else {
    columns->OpenIndex(std::move(index), directory->Hnsw());
    reader = std::move(columns);
  }
  auto holds = HoldFiles(directory, files, written);
  if (kept.from) {
    for (const auto& hold : kept.from->_holds) {
      if ((hold->Kinds() & ~kept_kinds) == 0) {
        holds.push_back(hold);
      }
    }
  }
  auto segment = std::make_shared<const Segment>(
    Segment::Private{}, std::move(holds), files, SegmentBytes(files.sizes),
    docs, BuildVersions().written);
  segment->_reader.Get([&] { return std::move(reader); });
  tracker.Disown();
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
                 doc_id_t docs, const SegmentFiles& files,
                 duckdb::StorageVersion version)
  : Segment{Private{}, HoldFiles(directory, files, files.kinds),
            files,     SegmentBytes(files.sizes),
            docs,      version} {}

Segment::Segment(uint64_t id, doc_id_t docs, uint64_t bytes,
                 std::shared_ptr<const SegmentReader>&& reader)
  : Segment{Private{}, {},   SegmentFiles{.id = id},
            bytes,     docs, BuildVersions().written} {
  _reader.Get([&] { return std::move(reader); });
}

std::shared_ptr<const Segment> Segment::Reopen() const {
  SDB_ASSERT(!InMemory());
  return std::make_shared<const Segment>(Private{}, FileHolds{_holds}, _files,
                                         _bytes, _docs, _version);
}

const SegmentReader& Segment::Reader() const {
  return *_reader.Get([&] {
    const auto& directory = Directory();
    return OpenReader(
      directory, _files,
      ReadSegment(directory.Db(), directory.Fs(), directory.Root(), _files));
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
