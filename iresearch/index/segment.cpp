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
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/parallel/task_scheduler.hpp>
#include <limits>
#include <utility>
#include <vector>

#include "iresearch/formats/column/norm_writer.hpp"
#include "iresearch/formats/column/segment_columns.hpp"
#include "iresearch/formats/format_utils.hpp"
#include "iresearch/index/segment_writer.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/group_commit.hpp"
#include "iresearch/utils/log.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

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

void CompactFile(duckdb::FileSystem& fs, std::string_view root,
                 const std::string& name) {
  try {
    SDB_IF_FAILURE("Segment::CompactOutOfMemory") {
      throw duckdb::OutOfMemoryException("intentional debug error");
    }
    fs.Compact({fs.JoinPath(root, name)});
  } catch (const duckdb::OutOfMemoryException& e) {
    SDB_DEBUG(IRESEARCH, "Keeping segment file '", name,
              "' in blocks: ", duckdb::ErrorData{e}.RawMessage());
  }
}

const StreamChunks* FindStream(std::span<const StreamChunks> streams,
                               StreamKey key) noexcept {
  const auto it = absl::c_lower_bound(
    streams, key,
    [](const StreamChunks& stream, StreamKey k) { return stream.key < k; });
  return it == streams.end() || it->key != key ? nullptr : &*it;
}

uint64_t StreamSize(std::span<const StreamChunks> streams, StreamKey key) {
  const auto* stream = FindStream(streams, key);
  return stream ? stream->size : 0;
}

class Inputs {
 public:
  explicit Inputs(const SegmentFileHolds& holds) : _holds{holds} {}

  size_t Of(size_t file) {
    const auto [it, inserted] = _slots.try_emplace(file, _inputs.size());
    if (inserted) {
      _inputs.push_back(_holds[file]->Input());
    }
    return it->second;
  }

  StreamView Open(duckdb::DatabaseInstance& db,
                  std::span<const FileStream> streams,
                  std::string_view name) const {
    return OpenStreams(db, _inputs, streams, name);
  }

 private:
  const SegmentFileHolds& _holds;
  std::vector<duckdb::shared_ptr<duckdb::InputFile>> _inputs;
  containers::FlatHashMap<size_t, size_t> _slots;
};

[[noreturn]] void Corrupted(std::string_view name, std::string_view what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDEX_CORRUPTED),
                  ERR_MSG("segment file '", name, "': ", what));
}

void CountDead(duckdb::DatabaseInstance& db, const SegmentFileHolds& holds,
               SegmentFiles& files) {
  SDB_ASSERT(holds.size() == files.files.size());
  const auto count = holds.size();
  std::vector<ColFooter> columns(count);
  std::vector<IdxFooter> indexes(count);
  containers::FlatHashMap<field_id, size_t> column_owners;
  containers::FlatHashMap<field_id, size_t> field_owners;
  containers::FlatHashMap<field_id, size_t> norm_owners;
  for (size_t i = count; i-- != 0;) {
    const auto& meta = holds[i]->Meta();
    const auto name = holds[i]->Name();
    if (!meta.columns.empty()) {
      const auto size = StreamSize(meta.streams, {.kind = StreamKind::Col});
      format_utils::ReadMetaBlob(name, meta.columns,
                                 [&](duckdb::BinaryDeserializer& in) {
                                   columns[i] = ReadColMeta(db, in, size);
                                 });
    }
    if (!meta.index.empty()) {
      const auto norms = StreamSize(meta.streams, {.kind = StreamKind::Nrm});
      format_utils::ReadMetaBlob(name, meta.index,
                                 [&](duckdb::BinaryDeserializer& in) {
                                   indexes[i] = ReadIdxMeta(in, name, norms);
                                 });
    }
    for (const auto& column : columns[i].columns) {
      column_owners.try_emplace(column.id, i);
    }
    for (const auto& group : indexes[i].terms.groups) {
      field_owners.try_emplace(group.id, i);
    }
#ifndef IRESEARCH_NO_VECTOR
    for (const auto& entry : indexes[i].hnsw) {
      field_owners.try_emplace(entry.id, i);
    }
#endif
    for (const auto& spec : indexes[i].norms) {
      norm_owners.try_emplace(spec.id, i);
    }
  }
  for (size_t i = 0; i != count; ++i) {
    uint64_t dead = 0;
    for (const auto& stream : holds[i]->Meta().streams) {
      if (PerField(stream.key.kind)) {
        const auto owner = field_owners.find(stream.key.field);
        if (owner == field_owners.end() || owner->second != i) {
          dead += stream.size;
        }
      }
    }
    for (const auto& column : columns[i].columns) {
      if (column_owners[column.id] != i) {
        dead += StoredBytes(column);
      }
    }
    for (const auto& spec : indexes[i].norms) {
      if (norm_owners[spec.id] != i) {
        for (const auto& region : spec.meta.regions) {
          dead += NormSlotsSize(region) +
                  (region.exceptions != 0 ? NormTableSize(region) : 0);
        }
      }
    }
    files.files[i].dead = dead;
  }
}

}  // namespace

std::shared_ptr<const Segment> OpenWritten(
  std::shared_ptr<const SegmentDirectory> directory, FileTracker& tracker,
  doc_id_t docs, const Segment* base) {
  tracker.Finish();
  if (!tracker.Written()) {
    return nullptr;
  }
  auto files = base ? base->Files() : SegmentFiles{.id = tracker.Id()};
  auto holds = base ? base->Holds() : SegmentFileHolds{};
  SDB_ASSERT(files.id == tracker.Id() &&
             (files.files.empty() || tracker.Number() > files.LastNumber()));
  const SegmentFile file{.number = tracker.Number(), .sizes = tracker.Sizes()};
  files.files.push_back(file);
  holds.push_back(
    std::make_shared<const SegmentFileHold>(directory, files.id, file));
  tracker.Disown();
  const bool pack = directory->Pack();
  if (pack) {
    CompactFile(directory->Fs(), directory->Root(), tracker.Name());
  }
  if (base) {
    CountDead(directory->Db(), holds, files);
  }
  const auto bytes = SegmentBytes(files);
  auto segment = std::make_shared<const Segment>(
    Segment::Private{}, std::move(directory), std::move(holds), docs,
    std::move(files), bytes, nullptr, nullptr);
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

SegmentFileHolds Segment::HoldsOf(
  const std::shared_ptr<const SegmentDirectory>& directory,
  const SegmentFiles& files) {
  SegmentFileHolds holds;
  holds.reserve(files.files.size());
  for (const auto& file : files.files) {
    holds.push_back(
      std::make_shared<const SegmentFileHold>(directory, files.id, file));
  }
  return holds;
}

Segment::Segment(std::shared_ptr<const SegmentDirectory> directory,
                 doc_id_t docs, SegmentFiles files)
  : Segment{Private{}, directory, HoldsOf(directory, files),
            docs,      files,     SegmentBytes(files),
            nullptr,   nullptr} {}

Segment::Segment(uint64_t id, doc_id_t docs, uint64_t bytes,
                 std::shared_ptr<const SegmentColumns> columns,
                 std::shared_ptr<const SegmentIndex> index)
  : Segment{Private{},
            nullptr,
            {},
            docs,
            SegmentFiles{.id = id},
            bytes,
            std::move(columns),
            std::move(index)} {}

std::shared_ptr<const Segment> Segment::Reopen() const {
  SDB_ASSERT(!InMemory());
  return std::make_shared<const Segment>(Private{}, _directory, _holds, _docs,
                                         _files, _bytes, nullptr, nullptr);
}

std::shared_ptr<const Segment> Segment::WithFiles(SegmentFiles files) const {
  SDB_ASSERT(!InMemory() && files.id == _files.id &&
             files.files.size() == _files.files.size());
  return std::make_shared<const Segment>(
    Private{}, _directory, _holds, _docs, std::move(files), _bytes,
    _columns.OpenedReader(), _index.OpenedReader());
}

std::shared_ptr<const SegmentColumns> Segment::OpenColumns() const {
  auto& db = Directory().Db();
  const auto files = _holds.size();
  std::vector<ColFooter> footers(files);
  containers::FlatHashMap<field_id, size_t> owners;
  for (size_t i = files; i-- != 0;) {
    const auto& meta = _holds[i]->Meta();
    if (meta.columns.empty()) {
      continue;
    }
    const auto size = StreamSize(meta.streams, {.kind = StreamKind::Col});
    format_utils::ReadMetaBlob(_holds[i]->Name(), meta.columns,
                               [&](duckdb::BinaryDeserializer& in) {
                                 footers[i] = ReadColMeta(db, in, size);
                               });
    for (const auto& column : footers[i].columns) {
      owners.try_emplace(column.id, i);
    }
  }
  Inputs inputs{_holds};
  std::vector<FileStream> streams;
  std::vector<size_t> ranges(files, std::numeric_limits<size_t>::max());
  for (size_t i = 0; i != files; ++i) {
    const auto* stream =
      FindStream(_holds[i]->Meta().streams, {.kind = StreamKind::Col});
    if (stream && absl::c_any_of(footers[i].columns, [&](const ColumnMeta& c) {
          return owners[c.id] == i;
        })) {
      ranges[i] = streams.size();
      streams.push_back({.file = inputs.Of(i), .stream = stream});
    }
  }
  const auto view = inputs.Open(
    db, streams, _holds.empty() ? std::string{} : _holds.front()->Name());
  ColFooter merged;
  for (size_t i = 0; i != files; ++i) {
    auto& footer = footers[i];
    if (merged.row_group_starts.empty()) {
      merged.row_group_starts = std::move(footer.row_group_starts);
    }
    for (auto& column : footer.columns) {
      if (owners[column.id] != i) {
        continue;
      }
      if (ranges[i] != std::numeric_limits<size_t>::max()) {
        RebaseColumn(column, view.ranges[ranges[i]].offset);
      }
      merged.columns.push_back(std::move(column));
    }
  }
  return std::make_shared<const SegmentColumns>(db, view.file,
                                                std::move(merged));
}

std::shared_ptr<const SegmentIndex> Segment::OpenIndex() const {
  auto& db = Directory().Db();
  const auto files = _holds.size();
  std::vector<IdxFooter> footers(files);
  containers::FlatHashMap<field_id, size_t> owners;
  containers::FlatHashMap<field_id, size_t> norm_owners;
  for (size_t i = files; i-- != 0;) {
    const auto& meta = _holds[i]->Meta();
    if (meta.index.empty()) {
      continue;
    }
    const auto norms = StreamSize(meta.streams, {.kind = StreamKind::Nrm});
    const auto name = _holds[i]->Name();
    format_utils::ReadMetaBlob(name, meta.index,
                               [&](duckdb::BinaryDeserializer& in) {
                                 footers[i] = ReadIdxMeta(in, name, norms);
                               });
    for (const auto& group : footers[i].terms.groups) {
      owners.try_emplace(group.id, i);
    }
#ifndef IRESEARCH_NO_VECTOR
    for (const auto& entry : footers[i].hnsw) {
      owners.try_emplace(entry.id, i);
    }
#endif
    for (const auto& spec : footers[i].norms) {
      norm_owners.try_emplace(spec.id, i);
    }
  }
  std::vector<field_id> fields;
  fields.reserve(owners.size());
  for (const auto& [field, file] : owners) {
    fields.push_back(field);
  }
  absl::c_sort(fields);

  Inputs inputs{_holds};
  const auto name = _holds.empty() ? std::string{} : _holds.front()->Name();
  const auto open = [&](StreamKind kind) {
    std::vector<FileStream> streams;
    for (const auto field : fields) {
      const auto file = owners[field];
      if (const auto* stream = FindStream(_holds[file]->Meta().streams,
                                          {.kind = kind, .field = field})) {
        streams.push_back({.file = inputs.Of(file), .stream = stream});
      }
    }
    return inputs.Open(db, streams, name);
  };
  const auto doc = open(StreamKind::Doc);
  const auto pos = open(StreamKind::Pos);
  const auto pay = open(StreamKind::Pay);
  const auto terms = open(StreamKind::Terms);
  const auto vectors = open(StreamKind::Vec);

  std::vector<FileStream> norm_streams;
  std::vector<size_t> norm_ranges(files, std::numeric_limits<size_t>::max());
  for (size_t i = 0; i != files; ++i) {
    const auto* stream =
      FindStream(_holds[i]->Meta().streams, {.kind = StreamKind::Nrm});
    if (stream &&
        absl::c_any_of(footers[i].norms, [&](const NormColumnSpec& spec) {
          return norm_owners[spec.id] == i;
        })) {
      norm_ranges[i] = norm_streams.size();
      norm_streams.push_back({.file = inputs.Of(i), .stream = stream});
    }
  }
  const auto nrm = inputs.Open(db, norm_streams, name);

  IndexInputs merged;
  auto& footer = merged.footer;
  for (const auto field : fields) {
    const auto file = owners[field];
    auto& own = footers[file];
    const auto vector_base = vectors.Base(field);
    auto group = absl::c_find_if(
      own.terms.groups,
      [&](const term_dict::TermsGroup& g) { return g.id == field; });
    if (group != own.terms.groups.end()) {
      auto heads = term_dict::HeadsOf(own.terms.fields, field);
      const auto* range = terms.Find(field);
      if (!term_dict::PlaceSections(*group, heads, range ? range->size : 0)) {
        Corrupted(_holds[file]->Name(), "term dictionary sections");
      }
      for (auto& head : heads) {
        if (head.ivf) {
          head.ivf->tree += vector_base;
          head.ivf->stats += vector_base;
        }
        footer.terms.fields.push_back(std::move(head));
      }
      merged.bases.push_back({
        .terms = range ? range->offset : 0,
        .postings =
          {
            .doc = doc.Base(field),
            .pos = pos.Base(field),
            .pay = pay.Base(field),
          },
      });
      footer.terms.groups.push_back(std::move(*group));
    }
#ifndef IRESEARCH_NO_VECTOR
    for (auto& entry : own.hnsw) {
      if (entry.id == field) {
        entry.meta.offset += vector_base;
        footer.hnsw.push_back(std::move(entry));
      }
    }
#endif
  }
  for (size_t i = 0; i != files; ++i) {
    for (auto& spec : footers[i].norms) {
      if (norm_owners[spec.id] != i) {
        continue;
      }
      if (norm_ranges[i] != std::numeric_limits<size_t>::max()) {
        const auto base = nrm.ranges[norm_ranges[i]].offset;
        for (auto& region : spec.meta.regions) {
          if (region.bits != 0) {
            region.file_offset += base;
          }
          if (region.exceptions != 0) {
            region.table_offset += base;
          }
        }
      }
      footer.norms.push_back(std::move(spec));
    }
  }
  merged.terms = terms.file;
  merged.vectors = vectors.file;
  merged.postings = {.doc = doc.file, .pos = pos.file, .pay = pay.file};
  merged.norms = SegmentNorms{nrm.file, footer.norms};
  return std::make_shared<const SegmentIndex>(db, std::move(merged),
                                              Directory().Hnsw());
}

const SegmentColumns& Segment::Columns() const {
  return _columns.Get([&] { return OpenColumns(); });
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
