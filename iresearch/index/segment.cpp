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
#include <absl/container/inlined_vector.h>

#include <iresearch/common/exception.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/serializer/binary_serializer.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/formats/format_utils.hpp"
#include "iresearch/index/path_fields.hpp"
#include "iresearch/index/segment_writer.hpp"
#include "iresearch/index/storage_versions.hpp"
#include "iresearch/search/detail/term_iterator.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/group_commit.hpp"
#include "iresearch/utils/log.hpp"

namespace irs {
namespace {

using PathKey = absl::InlinedVector<byte_type, 128>;

PathKey MakePathKey(field_id root, bytes_view path) {
  PathKey key;
  AppendPathKey(key, root, path);
  return key;
}

struct SyncFiles {
  duckdb::FileSystem* fs;
  std::vector<std::string> paths;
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
      throw duckdb::OutOfMemoryException("intentional debug error");
    }
    fs.Compact(paths);
  } catch (const duckdb::OutOfMemoryException& e) {
    SDB_DEBUG(IRESEARCH, "Keeping segment '", name,
              "' in blocks: ", duckdb::ErrorData{e}.RawMessage());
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

SegmentMeta ReadMeta(
  const SegmentDirectory& directory, const SegmentFiles& files,
  std::optional<duckdb::RenumberType> renumber = std::nullopt) {
  return ReadSegment(
    files, OpenSegmentFile(directory.Fs(), directory.Root(), files, kSegFile),
    renumber);
}

std::shared_ptr<const SegmentReader> OpenReader(
  const SegmentDirectory& directory, const SegmentFiles& files,
  std::optional<duckdb::RenumberType> renumber = std::nullopt) {
  return std::make_shared<const SegmentReader>(
    directory.Fs(), directory.Root(), files,
    ReadMeta(directory, files, renumber), directory.Hnsw());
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
  auto groups = format_utils::View(index.groups);
  duckdb::FilePin kept_groups;
  if (keep_index) {
    index.meta = ReadMeta(kept.from->Directory(), kept.from->Files());
    if (const auto& file = index.meta.file) {
      kept_groups =
        file->Pin(index.meta.groups, file->GetSize() - index.meta.groups);
      groups = {reinterpret_cast<const char*>(kept_groups.Ptr()),
                static_cast<size_t>(kept_groups.Size())};
    }
  }
  auto seg = WriteSegment(
    tracker, groups,
    [&](duckdb::BinarySerializer& out) {
      WriteSegmentColumns(out, keep_columns ? kept.from->Reader() : *columns);
      WriteSegmentIndex(out, index.meta);
    },
    docs < DEFAULT_ROW_GROUP_SIZE ? compression::kLz4 : compression::kLz4Hc3);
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
    seg.reset();
    columns.reset();
    index = {};
    if (directory->Pack()) {
      CompactFiles(directory->Fs(), directory->Root(), tracker.Name(), written);
    }
    reader = OpenReader(*directory, files);
  } else {
    if (!groups.empty()) {
      index.meta.groups = seg->GetSize() - groups.size();
      index.meta.file = std::move(seg);
    }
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
  SyncFiles files{.fs = &directory.Fs()};
  for (const auto& written : segments) {
    const auto names = SegmentFileNames(written.segment->Files());
    irs::containers::ReserveMore(files.paths, names.size());
    for (const auto& name : names) {
      files.paths.push_back(directory.Fs().JoinPath(directory.Root(), name));
    }
  }
  duckdb::TaskScheduler::BlockingScope blocking;
  FlushSyncs().Submit(files, SyncBatch);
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
    return OpenReader(directory, _entry.files, directory.Renumber());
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

bool Segment::PrefetchPaths(field_id root, bytes_view prefix) const {
  const auto* paths = Field(field_limits::kPaths);
  if (!paths) {
    return false;
  }
  const auto key = MakePathKey(root, prefix);
  const bytes_view from{key.data(), key.size()};
  return paths->PrefetchRange(from, UpperBoundOf(from));
}

field_id Segment::PathField(field_id root, bytes_view path) const {
  const auto* paths = Field(field_limits::kPaths);
  if (!paths) {
    return field_limits::invalid();
  }
  const auto key = MakePathKey(root, path);
  const auto meta = paths->Lookup({key.data(), key.size()});
  if (meta.docs_count == 0) {
    return field_limits::invalid();
  }
  return ReadPathField(root, meta);
}

void Segment::VisitPathFields(
  field_id root, bytes_view prefix,
  absl::FunctionRef<void(field_id field, bytes_view path)> visit) const {
  const auto* paths = Field(field_limits::kPaths);
  if (!paths) {
    return;
  }
  const auto from = MakePathKey(root, prefix);
  const bytes_view keys{from.data(), from.size()};
  const auto it = paths->iterator();
  for (bool more = it->seek_ge(keys) != SeekResult::End;
       more && it->value().starts_with(keys); more = it->next()) {
    visit(ReadPathField(root, it->cookie()), PathKeyPath(it->value()));
  }
}

bstring Segment::PathKeyOf(field_id field) const {
  SDB_ASSERT(field_limits::IsPath(field));
  if (const auto* paths = Field(field_limits::kPaths)) {
    for (auto it = paths->iterator(); it->next();) {
      const auto key = it->value();
      if (ReadPathField(PathKeyRoot(key), it->cookie()) == field) {
        return bstring{key};
      }
    }
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INDEX_CORRUPTED),
    ERR_MSG("path field ", PathNumberOf(field), " of a segment has no path"));
}

}  // namespace irs
