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

#include "iresearch/index/segment/segment.hpp"

#include <absl/algorithm/container.h>

#include <exception>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/formats/segment_file.hpp"
#include "iresearch/index/segment/writer.hpp"
#include "iresearch/index/storage_versions.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/path.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/log/log.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/sync/group_commit.hpp"

namespace irs {
namespace {

struct SyncRequest {
  std::vector<std::unique_ptr<duckdb::FileHandle>> files;
  std::exception_ptr error;
};

// Starts writing all files back before it waits for any, so their blocks are
// allocated in one journal transaction.
void SyncBatch(GroupCommit<SyncRequest>::Batch batch) {
  SDB_PARK_ONCE_ON_FAILURE("pause_segment_sync");
  for (const auto* request : batch) {
    for (const auto& file : request->files) {
      file->HintWriteback(0, 0);
    }
  }
  for (auto* request : batch) {
    try {
      for (const auto& file : request->files) {
        file->Sync();
      }
    } catch (...) {
      request->error = std::current_exception();
    }
  }
}

GroupCommit<SyncRequest>& FlushSyncs() {
  static GroupCommit<SyncRequest> syncs;
  return syncs;
}

void CompactFiles(duckdb::FileSystem& fs, std::string_view root,
                  std::string_view name, uint8_t kinds) {
  const auto files = SegmentFileNames(name, kinds);
  std::vector<std::string> paths;
  paths.reserve(files.size());
  for (const auto& file : files) {
    paths.push_back(fs.JoinPath(root, file));
  }
  if (paths.empty()) {
    return;
  }
  try {
    SDB_IF_FAILURE("Segment::CompactOutOfMemory") {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_OUT_OF_MEMORY),
                      ERR_MSG("intentional debug error"));
    }
    fs.Compact(paths);
  } catch (const InsufficientResources& error) {
    SDB_DEBUG(IRESEARCH, "Keeping segment '", name,
              "' in blocks: ", error.Message());
  }
}

Segment::Parts MakeParts(const SegmentDirectory& directory, uint8_t kinds) {
  uint8_t held = 0;
  for (size_t part = 0; part != kFileParts.size(); ++part) {
    if ((kinds & kFileParts[part]) != 0) {
      held |= static_cast<uint8_t>(1U << part);
    }
  }
  Segment::Parts parts{};
  if (held == 0) {
    return parts;
  }
  auto* refs = new SegmentPartRefs{held};
  ForEachSetBit(held, [&](uint32_t part) { parts[part] = refs; });
  if (const auto& released = directory.Released()) {
    ForEachSetBit(held, [&](uint32_t) { released->Acquire(); });
  }
  return parts;
}

std::shared_ptr<const SegmentReader> OpenReader(
  const SegmentDirectory& directory, const SegmentFiles& files,
  SegmentMeta&& meta) {
  return std::make_shared<const SegmentReader>(
    directory.Fs(), directory.Root(), files, std::move(meta), directory.Hnsw());
}

}  // namespace

std::shared_ptr<const Segment> OpenWritten(
  const std::shared_ptr<const SegmentDirectory>& directory,
  FileTracker& tracker, uint64_t id, uint32_t docs,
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
    kept_index = ReadSegment(from.Fs(), from.Root(), kept.from->Files());
  }
  const auto bytes = WriteSegment(
    tracker,
    [&](duckdb::BinarySerializer& out) {
      WriteSegmentColumns(out, keep_columns ? kept.from->Reader() : *columns);
      WriteSegmentIndex(out, keep_index ? kept_index : index.meta);
    },
    docs < duckdb::DEFAULT_ROW_GROUP_SIZE ? compression::kLz4
                                          : compression::kLz4Hc3);
  const auto written = tracker.Kinds();
  auto files = tracker.Written(id);
  if (kept.from) {
    const auto& base = kept.from->Files();
    ForEachSetBit(base.kinds & kept_kinds, [&](uint32_t bit) {
      const auto kind = static_cast<uint8_t>(1U << bit);
      files.Add(kind, base.Id(kind), base.Size(kind), base.Tag(kind));
    });
  }
  std::shared_ptr<const SegmentReader> reader;
  if (directory->Pack() || kept.from) {
    columns.reset();
    index = {};
    if (directory->Pack()) {
      CompactFiles(directory->Fs(), directory->Root(), tracker.Name(), written);
    }
    reader = OpenReader(*directory, files,
                        ParseSegmentBody(files, format_utils::View(bytes)));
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
  segment->_parts = MakeParts(*directory, written);
  if (kept.from) {
    SDB_ASSERT(kept.from->Directory().Released() == directory->Released());
    const auto part = static_cast<size_t>(absl::c_find(kFileParts, kept_kinds) -
                                          kFileParts.begin());
    auto* refs = kept.from->_parts[part];
    refs->Hold(part);
    segment->_parts[part] = refs;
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
  if (duckdb::Path::IsRemote(directory.Root())) {
    return;
  }
  SyncRequest request;
  for (const auto& written : segments) {
    const auto names = SegmentFileNames(written.segment->Files());
    irs::containers::ReserveMore(request.files, names.size());
    for (const auto& name : names) {
      request.files.push_back(
        directory.Fs().OpenFile(directory.Fs().JoinPath(directory.Root(), name),
                                duckdb::FileFlags::FILE_FLAGS_READ));
    }
  }
  duckdb::TaskScheduler::BlockingScope blocking;
  FlushSyncs().Submit(request, SyncBatch);
  if (request.error) {
    std::rethrow_exception(request.error);
  }
}

Segment::Segment(const std::shared_ptr<const SegmentDirectory>& directory,
                 const SegmentEntry& entry)
  : Segment{Private{}, directory, MakeParts(*directory, entry.files.kinds),
            entry, SegmentBytes(entry.files.sizes)} {}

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

Segment::Segment(uint64_t id, uint32_t docs, uint64_t bytes,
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
                      ReadSegment(directory.Fs(), directory.Root(),
                                  _entry.files, directory.Renumber()));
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
