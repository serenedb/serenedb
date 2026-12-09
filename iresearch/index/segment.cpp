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

#include <array>
#include <duckdb/common/exception.hpp>
#include <duckdb/common/fault_points.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/parallel/task_scheduler.hpp>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/formats/format_utils.hpp"
#include "iresearch/index/segment_writer.hpp"
#include "iresearch/index/storage_versions.hpp"
#include "iresearch/utils/bit_utils.hpp"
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

Segment::Parts MakeParts(const SegmentDirectory& directory,
                         const SegmentFiles& files, uint8_t kinds) {
  std::array<uint64_t, kFileParts.size()> numbers{};
  uint8_t held = 0;
  for (size_t part = 0; part != kFileParts.size(); ++part) {
    const auto part_kinds =
      static_cast<uint8_t>(files.kinds & kinds & kFileParts[part]);
    if (part_kinds != 0) {
      held |= static_cast<uint8_t>(1U << part);
      numbers[part] = files.Id(LowestKind(part_kinds));
    }
  }
  std::array<std::unique_ptr<SegmentFileUsers>, kFileParts.size()> made;
  Segment::Parts parts{};
  ForEachSetBit(held, [&](uint32_t part) {
    if (parts[part]) {
      return;
    }
    uint8_t same = 0;
    ForEachSetBit(held, [&](uint32_t other) {
      if (numbers[other] == numbers[part]) {
        same |= static_cast<uint8_t>(1U << other);
      }
    });
    made[part] = std::make_unique<SegmentFileUsers>(same);
    ForEachSetBit(same,
                  [&](uint32_t other) { parts[other] = made[part].get(); });
  });
  if (const auto& released = directory.Released()) {
    ForEachSetBit(held, [&](uint32_t) { released->Acquire(); });
  }
  for (auto& users : made) {
    users.release();
  }
  return parts;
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
  SDB_ASSERT(!kept.from ||
             (kept.from->Entry().version == BuildVersions().written &&
              (kept.from->Files().kinds & kept_kinds) != 0 &&
              (tracker.Kinds() & kept_kinds) == 0));
  SegmentMeta kept_index;
  if (keep_index) {
    const auto& from = kept.from->Directory();
    kept_index =
      ReadSegment(from.Db(), from.Fs(), from.Root(), kept.from->Files());
  }
  const auto bytes = WriteSegment(tracker, [&](duckdb::BinarySerializer& out) {
    WriteSegmentColumns(out, keep_columns ? kept.from->Reader() : *columns);
    WriteSegmentIndex(out, keep_index ? kept_index : index.meta);
  });
  const auto written = tracker.Kinds();
  auto files = tracker.Written(id);
  if (kept.from) {
    const auto& base = kept.from->Files();
    ForEachSetBit(base.kinds & kept_kinds, [&](uint32_t bit) {
      const auto kind = static_cast<uint8_t>(1U << bit);
      files.Add(kind, base.Id(kind), base.Size(kind));
    });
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
      ParseSegmentBody(directory->Db(), files, format_utils::View(bytes)));
  } else {
    columns->OpenIndex(std::move(index), directory->Hnsw());
    reader = std::move(columns);
  }
  auto segment =
    std::make_shared<Segment>(Segment::Private{}, directory, Segment::Parts{},
                              SegmentEntry{
                                .files = files,
                                .rows = docs,
                                .version = BuildVersions().written,
                              },
                              SegmentBytes(files.sizes));
  segment->_parts = MakeParts(*directory, files, written);
  if (kept.from) {
    SDB_ASSERT(kept.from->Directory().Released() == directory->Released());
    const auto part = static_cast<size_t>(absl::c_find(kFileParts, kept_kinds) -
                                          kFileParts.begin());
    auto* users = kept.from->_parts[part];
    users->Hold(part);
    segment->_parts[part] = users;
  }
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

Segment::Segment(const std::shared_ptr<const SegmentDirectory>& directory,
                 const SegmentEntry& entry)
  : Segment{Private{}, directory,
            MakeParts(*directory, entry.files, entry.files.kinds), entry,
            SegmentBytes(entry.files.sizes)} {}

Segment::~Segment() {
  if (!_directory) {
    return;
  }
  _reader.Reset();
  const auto& released = _directory->Released();
  for (size_t part = 0; part != _parts.size(); ++part) {
    if (_parts[part] && _parts[part]->Release(part) && released) {
      const auto kinds =
        static_cast<uint8_t>(_entry.files.kinds & kFileParts[part]);
      released->Release(FileName(_entry.files.Id(LowestKind(kinds))), kinds);
    }
  }
}

Segment::Segment(uint64_t id, doc_id_t docs, uint64_t bytes,
                 std::shared_ptr<const SegmentReader>&& reader)
  : Segment{Private{},
            nullptr,
            {},
            SegmentEntry{
              .files = {.id = id},
              .rows = docs,
              .version = BuildVersions().written,
            },
            bytes} {
  _reader.Get([&] { return std::move(reader); });
}

std::shared_ptr<const Segment> Segment::Reopen() const {
  SDB_ASSERT(!InMemory());
  auto reopened = std::make_shared<const Segment>(Private{}, _directory, _parts,
                                                  _entry, _bytes);
  for (size_t part = 0; part != _parts.size(); ++part) {
    if (_parts[part]) {
      _parts[part]->Hold(part);
    }
  }
  return reopened;
}

const SegmentReader& Segment::Reader() const {
  return *_reader.Get([&] {
    const auto& directory = Directory();
    return OpenReader(directory, _entry.files,
                      ReadSegment(directory.Db(), directory.Fs(),
                                  directory.Root(), _entry.files));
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
