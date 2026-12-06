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

#include "index_dir.hpp"

#include <absl/algorithm/container.h>

#include <duckdb/common/memory_file_system.hpp>
#include <duckdb/main/database_file_opener.hpp>
#include <iresearch/formats/format_utils.hpp>
#include <iresearch/formats/hnsw/hnsw_bases.hpp>
#include <iresearch/formats/index/index_writer.hpp>
#include <iresearch/index/document_mask.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/merge_writer.hpp>
#include <iresearch/index/segment_meta.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/duckdb_engine.hpp>

namespace tests {
namespace {

StorageKind KindOf(std::string_view root) {
  if (root.starts_with(duckdb::MemoryFileSystem::PREFIX)) {
    return StorageKind::Memory;
  }
  return duckdb::DatabaseFileSystem::IsRemote(root) ? StorageKind::Remote
                                                    : StorageKind::Local;
}

}  // namespace

std::shared_ptr<const irs::IndexFieldOptions> FieldOptions(
  irs::ColumnOptionsProvider columns, uint32_t row_group_size,
  irs::AnnFieldsByColumn anns, irs::NormColumnIdProvider norms) {
  if (!norms) {
    norms = [next =
               std::make_shared<std::atomic<irs::field_id>>(0)](irs::field_id) {
      return next->fetch_add(1, std::memory_order_relaxed);
    };
  }
  return std::make_shared<const irs::FunctionFieldOptions>(
    std::move(columns), std::move(norms), row_group_size, std::move(anns));
}

irs::WrittenSegment MakeSegment(
  uint64_t id, irs::doc_id_t docs, irs::doc_id_t live, uint64_t bytes,
  std::unique_ptr<const irs::SegmentColumns> columns) {
  SDB_ASSERT(live <= docs);
  if (!columns) {
    columns = std::make_unique<const irs::SegmentColumns>(
      irs::DuckDBEngine::Instance().instance(),
      std::vector<std::unique_ptr<irs::ColumnReader>>{});
  }
  irs::WrittenSegment written{
    .segment = std::make_shared<const irs::Segment>(
      id, docs, bytes, std::move(columns),
      std::make_unique<const irs::SegmentIndex>()),
  };
  if (live != docs) {
    irs::DocumentMaskBuilder deleted;
    deleted.AddRange(irs::doc_limits::min(),
                     irs::doc_limits::min() + (docs - live));
    written.deleted =
      std::make_shared<const irs::DocumentMask>(std::move(deleted).Finish());
  }
  return written;
}

EmptySegment::EmptySegment(irs::doc_id_t docs)
  : irs::WrittenSegment{MakeSegment(0, docs, docs, 0)},
    irs::SegmentView{*segment, nullptr, nullptr, 0} {}

std::set<std::string> FilesOf(const irs::SegmentView& segment, uint8_t kinds) {
  auto files = segment.Base().Files();
  files.kinds = kinds;
  auto names = irs::SegmentFileNames(files);
  return {std::make_move_iterator(names.begin()),
          std::make_move_iterator(names.end())};
}

uint64_t Reader::Docs() const noexcept {
  uint64_t docs = 0;
  for (const auto& view : _views) {
    docs += view.Docs();
  }
  return docs;
}

uint64_t Reader::LiveDocs() const noexcept {
  uint64_t docs = 0;
  for (const auto& view : _views) {
    docs += view.LiveDocs();
  }
  return docs;
}

void Reader::Open() const {
  for (const auto& view : _views) {
    view.Base().Columns();
    view.Base().Index();
  }
}

void Reader::Rebuild() {
  _views.clear();
  _views.reserve(_segments.size());
  for (const auto& segment : _segments) {
    _views.push_back(segment.View());
  }
}

void Reader::Add(std::span<const irs::WrittenSegment> segments) {
  for (const auto& segment : segments) {
    if (segment.segment) {
      _segments.push_back(segment);
    }
  }
  Rebuild();
}

void Reader::Remove(const irs::DocRemoval& removal) {
  for (const auto& group : removal.groups) {
    const auto it =
      absl::c_find_if(_segments, [&](const irs::WrittenSegment& segment) {
        return segment.segment->Id() == group.segment;
      });
    if (it == _segments.end()) {
      continue;
    }
    irs::DocumentMaskBuilder deleted{group.docs};
    if (it->deleted) {
      deleted.Merge(*it->deleted);
    }
    if (deleted.Count() >= it->segment->Docs()) {
      _segments.erase(it);
      continue;
    }
    it->deleted =
      std::make_shared<const irs::DocumentMask>(std::move(deleted).Finish());
  }
  Rebuild();
}

size_t Reader::Merge(
  const std::shared_ptr<const irs::SegmentDirectory>& directory,
  const irs::SegmentWriterOptions& options, uint64_t id,
  std::span<const irs::SegmentView* const> candidates,
  const irs::MergeWriter::FlushProgress& progress) {
  if (candidates.empty()) {
    return 0;
  }
  std::vector<irs::SegmentView> sources;
  sources.reserve(candidates.size());
  for (const auto* candidate : candidates) {
    sources.push_back(*candidate);
  }
  irs::MergeWriter merger{directory, options};
  merger.Reset(sources);
  auto merged = merger.Flush(id, progress);
  if (!merged.segment) {
    return 0;
  }
  std::erase_if(_segments, [&](const irs::WrittenSegment& segment) {
    return absl::c_any_of(sources, [&](const irs::SegmentView& source) {
      return source.Id() == segment.segment->Id();
    });
  });
  _segments.push_back(std::move(merged));
  Rebuild();
  return candidates.size();
}

Reader Reader::Reopen(
  const std::shared_ptr<const irs::SegmentDirectory>& directory) const {
  Reader reopened;
  reopened._segments.reserve(_segments.size());
  for (const auto& [segment, deleted] : _segments) {
    SDB_ASSERT(!segment->InMemory());
    reopened._segments.push_back({
      .segment = std::make_shared<const irs::Segment>(
        directory, segment->Id(), segment->Docs(), segment->Version()),
      .deleted = deleted,
    });
  }
  reopened.Rebuild();
  return reopened;
}

IndexDir::State::State(duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
                       std::string root, StorageKind kind,
                       std::shared_ptr<Segments> segments, bool owner)
  : db{db},
    fs{fs},
    root{std::move(root)},
    kind{kind},
    owner{owner},
    segments{std::move(segments)},
    directory{std::make_shared<const irs::SegmentDirectory>(
      db, fs, this->root, this->segments->released,
      std::make_shared<irs::HnswBases>(), kind == StorageKind::Memory)} {}

IndexDir::State::~State() {
  if (kind != StorageKind::Memory || !owner) {
    return;
  }
  try {
    fs.RemoveDirectory(root);
  } catch (...) {
  }
}

IndexDir::IndexDir(duckdb::DatabaseInstance& db, std::string_view root)
  : IndexDir{db, duckdb::FileSystem::GetFileSystem(db), root} {}

IndexDir::IndexDir(duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
                   std::string_view root)
  : _state{std::make_shared<State>(db, fs, std::string{root}, KindOf(root),
                                   std::make_shared<Segments>(), true)} {}

std::unique_ptr<duckdb::BufferedFileWriter> IndexDir::Create(
  std::string_view name) const {
  return irs::format_utils::OpenOutput(Fs(), Root(), name);
}

duckdb::shared_ptr<duckdb::InputFile> IndexDir::Open(
  std::string_view name, duckdb::MappedFileAccess access) const {
  return Fs().OpenInputFile(Fs().JoinPath(Root(), name), access);
}

irs::bstring IndexDir::ReadWhole(std::string_view name) const {
  return irs::ReadWhole<irs::bstring>(duckdb::QueryContext{}, Fs(),
                                      Fs().JoinPath(Root(), name));
}

bool IndexDir::Has(std::string_view name) const {
  return Fs().FileExists(Fs().JoinPath(Root(), name));
}

bool IndexDir::Remove(std::string_view name) const {
  return Fs().TryRemoveFile(Fs().JoinPath(Root(), name));
}

void IndexDir::Rename(std::string_view src, std::string_view dst) const {
  Fs().MoveFile(Fs().JoinPath(Root(), src), Fs().JoinPath(Root(), dst));
}

void IndexDir::Sync(std::span<const std::string_view> names) const {
  duckdb::vector<std::string> paths;
  for (const auto name : names) {
    paths.push_back(Fs().JoinPath(Root(), name));
  }
  Fs().SyncFiles(paths);
}

void IndexDir::Compact(std::string_view name) const {
  Fs().Compact({Fs().JoinPath(Root(), name)});
}

std::vector<std::string> IndexDir::Files() const {
  std::vector<std::string> files;
  Fs().ListFiles(Root(),
                 [&](duckdb::OpenFileInfo& info) {
                   if (!duckdb::FileSystem::IsDirectory(info)) {
                     files.push_back(std::move(info.path));
                   }
                 },
                 nullptr, {.strict = true});
  return files;
}

SegmentTracker& IndexDir::Tracker(std::string_view segment) const {
  absl::MutexLock lock{&_state->trackers_mutex};
  auto& tracker = _state->trackers[segment];
  if (!tracker) {
    tracker = std::make_unique<SegmentTracker>(Fs(), Root(), segment);
  }
  return *tracker;
}

namespace {

PartWriter* PartMeta(SegmentTracker& tracker, uint8_t kind) {
  if (kind == irs::kColFile) {
    return &tracker.Meta().columns;
  }
  return kind == irs::kIdxFile ? &tracker.Meta().index : nullptr;
}

}  // namespace

WrittenFile IndexDir::Sizes(std::string_view segment, uint8_t kind) const {
  auto& tracker = Tracker(segment);
  const auto* meta = PartMeta(tracker, kind);
  return {
    .file = tracker.Files()[irs::KindIndex(kind)],
    .meta = meta ? *meta : PartWriter{},
  };
}

void IndexDir::Adopt(std::string_view segment, uint8_t kind,
                     const WrittenFile& written) const {
  auto& tracker = Tracker(segment);
  if (written.file != 0) {
    tracker.Add(kind);
    tracker.Closed(kind, written.file);
  }
  if (auto* meta = PartMeta(tracker, kind)) {
    *meta = written.meta;
  }
}

std::unique_ptr<irs::SegmentIndex> IndexDir::OpenIndex(
  std::string_view segment) const {
  auto& tracker = Tracker(segment);
  return std::make_unique<irs::SegmentIndex>(
    Db(), Fs(), Root(), segment, tracker.Files(),
    IndexMetaOf(Db(), tracker.Files(), tracker.Meta().index),
    Directory()->Hnsw());
}

std::unique_ptr<irs::SegmentIndex> IndexDir::CommitNorms(
  std::string_view segment, irs::WrittenNorms norms) const {
  auto& tracker = Tracker(segment);
  irs::IndexWriter idx{tracker};
  CommitIndex(tracker, idx, {}, std::move(norms));
  return OpenIndex(segment);
}

size_t IndexDir::RemoveReleased() const {
  const auto before = Files();
  irs::RemoveReleased(Db(), Fs(), Root(), *Released());
  const auto after = Files();
  const irs::containers::FlatHashSet<std::string_view> kept{after.begin(),
                                                            after.end()};
  return static_cast<size_t>(absl::c_count_if(
    before, [&](const std::string& name) { return !kept.contains(name); }));
}

irs::SegmentSession IndexDir::Session(const IndexOptions& options) const {
  irs::SegmentSession session{
    Directory(),
    {.scorer = options.scorer, .workers = options.workers},
    SegmentIds(),
    options.limits};
  session.SetFieldOptions(options.fields);
  return session;
}

void IndexDir::Commit(irs::SegmentSession& session) const {
  Add(session.Flush(true));
  session.Abort();
}

void IndexDir::Add(std::span<const irs::WrittenSegment> segments) const {
  absl::MutexLock lock{&_state->segments->mutex};
  _state->segments->committed.Add(segments);
}

void IndexDir::Remove(const irs::DocRemoval& removal) const {
  absl::MutexLock lock{&_state->segments->mutex};
  _state->segments->committed.Remove(removal);
}

size_t IndexDir::Merge(const irs::CompactionPolicy& policy,
                       const IndexOptions& options,
                       const irs::MergeWriter::FlushProgress& progress) const {
  absl::MutexLock lock{&_state->segments->mutex};
  auto& committed = _state->segments->committed;
  irs::Compaction candidates;
  policy(candidates, committed, {});
  return committed.Merge(Directory(), options.Writer(),
                         irs::NextSegmentId(SegmentIds()), candidates,
                         progress);
}

size_t IndexDir::Merge(std::span<const irs::SegmentView* const> candidates,
                       const IndexOptions& options,
                       const irs::MergeWriter::FlushProgress& progress) const {
  absl::MutexLock lock{&_state->segments->mutex};
  return _state->segments->committed.Merge(Directory(), options.Writer(),
                                           irs::NextSegmentId(SegmentIds()),
                                           candidates, progress);
}

void IndexDir::Clear() const {
  absl::MutexLock lock{&_state->segments->mutex};
  _state->segments->committed = {};
}

Reader IndexDir::Read() const {
  absl::MutexLock lock{&_state->segments->mutex};
  return _state->segments->committed;
}

IndexDir IndexDir::Over(duckdb::FileSystem& fs) const {
  auto result = *this;
  result._state =
    std::make_shared<State>(Db(), fs, Root(), Kind(), _state->segments, false);
  return result;
}

IndexDir IndexDir::Reopen() const {
  IndexDir reopened{Db(), Fs(), Root()};
  reopened._state->owner = false;

  auto committed = Read().Reopen(reopened.Directory());
  for (const auto& segment : committed) {
    irs::ReserveSegmentId(reopened.SegmentIds(), segment.Id());
  }
  irs::ReserveSegmentId(reopened.SegmentIds(),
                        SegmentIds().load(std::memory_order_relaxed));
  absl::MutexLock lock{&reopened._state->segments->mutex};
  reopened._state->segments->committed = std::move(committed);
  return reopened;
}

irs::SegmentMeta MetaOf(duckdb::DatabaseInstance& db,
                        const irs::SegmentFileSizes& sizes,
                        const PartWriter& columns, const PartWriter& index) {
  irs::SegmentFiles files{.sizes = sizes};
  for (size_t kind = 0; kind != irs::kFileKinds; ++kind) {
    if (sizes[kind] != 0) {
      files.kinds |= static_cast<uint8_t>(1U << kind);
    }
  }
  return irs::ParseSegmentMeta(
    db, files.id,
    irs::SealSegment(files, [&](duckdb::BinarySerializer& out) {
      if (columns) {
        columns(out);
      }
      if (index) {
        index(out);
      }
    }));
}

irs::ColumnsMeta ColumnsMetaOf(duckdb::DatabaseInstance& db, uint64_t size,
                               const PartWriter& columns) {
  irs::SegmentFileSizes sizes{};
  sizes[irs::KindIndex(irs::kColFile)] = size;
  return MetaOf(db, sizes, columns, {}).columns;
}

irs::IndexMeta IndexMetaOf(duckdb::DatabaseInstance& db,
                           const irs::SegmentFileSizes& sizes,
                           const PartWriter& index) {
  auto files = sizes;
  files[irs::KindIndex(irs::kColFile)] = 0;
  return MetaOf(db, files, {}, index).index;
}

std::string Serialized(const PartWriter& part) {
  return irs::format_utils::Serialized([&](duckdb::BinarySerializer& out) {
    if (part) {
      part(out);
    }
  });
}

PartWriter ColumnsPart(duckdb::DatabaseInstance& db,
                       const irs::SegmentFileSizes& sizes,
                       const irs::SegmentColumns& columns) {
  auto copy = std::make_shared<const irs::SegmentColumns>(
    db, nullptr,
    ColumnsMetaOf(db, sizes[irs::KindIndex(irs::kColFile)],
                  [&](duckdb::BinarySerializer& out) {
                    irs::WriteSegmentColumns(out, columns);
                  }));
  return [copy](duckdb::BinarySerializer& out) {
    irs::WriteSegmentColumns(out, *copy);
  };
}

PartWriter IndexPart(irs::IndexMeta meta) {
  return [meta = std::make_shared<const irs::IndexMeta>(std::move(meta))](
           duckdb::BinarySerializer& out) {
    irs::WriteSegmentIndex(out, *meta);
  };
}

ColWriter::ColWriter(duckdb::DatabaseInstance& db, SegmentTracker& tracker,
                     irs::WriteTier tier)
  : _writer{db, tracker, tier}, _tracker{tracker} {}

bool ColWriter::Commit(uint64_t rows) {
  return Commit(rows, [] { return true; });
}

bool ColWriter::Commit(uint64_t rows, absl::FunctionRef<bool()> progress) {
  if (!_writer.Commit(rows, progress)) {
    return false;
  }
  if (auto reader = _writer.TakeReader()) {
    if (!reader->Columns().empty() ||
        (_tracker.Kinds() & irs::kColFile) != 0) {
      _tracker.Meta().columns =
        ColumnsPart(_writer.Database(), _tracker.Files(), *reader);
    }
    _reader = std::move(reader);
  }
  return true;
}

void CommitIndex(SegmentTracker& tracker, irs::IndexWriter& index,
                 irs::PostingsInputs postings, irs::WrittenNorms norms) {
  auto inputs = index.Commit(std::move(postings), std::move(norms));
  const auto& meta = inputs.meta;
  if (inputs.file || !meta.terms.fields.empty() || !meta.norms.empty() ||
      !meta.hnsw.empty() || !meta.ivf.empty()) {
    tracker.Meta().index = IndexPart(std::move(inputs.meta));
  }
}

WriteScratch::WriteScratch(duckdb::DatabaseInstance& db, std::string_view root)
  : _dir{db, root}, _ctx{db.GetBufferManager(), _out} {
  _out.Prepare(_dir.Tracker("scratch"));
}

}  // namespace tests
