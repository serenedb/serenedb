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
#include <absl/strings/str_cat.h>

#include <duckdb/common/memory_file_system.hpp>
#include <duckdb/main/database_file_opener.hpp>
#include <iresearch/formats/format_utils.hpp>
#include <iresearch/formats/hnsw/hnsw_bases.hpp>
#include <iresearch/formats/index/index_writer.hpp>
#include <iresearch/index/document_mask.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/merge_writer.hpp>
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

std::set<std::string> FilesOf(const irs::SegmentView& segment) {
  auto names = irs::SegmentFileNames(segment.Base().Files());
  return {std::make_move_iterator(names.begin()),
          std::make_move_iterator(names.end())};
}

std::shared_ptr<const irs::Segment> OpenFinished(irs::FileTracker& tracker,
                                                 irs::doc_id_t docs) {
  return irs::OpenWritten(
    std::make_shared<const irs::SegmentDirectory>(
      tracker.Db(), tracker.Fs(), std::string{tracker.Root()}, nullptr,
      std::make_shared<irs::HnswBases>(), false),
    tracker, docs, nullptr);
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
        directory, segment->Docs(), segment->Files()),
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

void IndexDir::Seal(std::string_view name) const {
  std::string segment;
  {
    absl::MutexLock lock{&_state->trackers_mutex};
    for (const auto& [key, tracker] : _state->trackers) {
      if (tracker->Name() == name) {
        segment = key;
        break;
      }
    }
  }
  if (!segment.empty()) {
    Sizes(segment);
  }
}

duckdb::shared_ptr<duckdb::InputFile> IndexDir::Open(
  std::string_view name, duckdb::MappedFileAccess access) const {
  Seal(name);
  return Fs().OpenInputFile(Fs().JoinPath(Root(), name), access);
}

irs::bstring IndexDir::ReadWhole(std::string_view name) const {
  Seal(name);
  return irs::ReadWhole<irs::bstring>(duckdb::QueryContext{}, Fs(),
                                      Fs().JoinPath(Root(), name));
}

bool IndexDir::Has(std::string_view name) const {
  return Fs().FileExists(Fs().JoinPath(Root(), name));
}

bool IndexDir::Remove(std::string_view name) const {
  {
    absl::MutexLock lock{&_state->trackers_mutex};
    for (auto it = _state->trackers.begin(); it != _state->trackers.end();
         ++it) {
      if (it->second->Name() == name) {
        _state->sizes.erase(it->first);
        _state->trackers.erase(it);
        break;
      }
    }
  }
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

uint64_t IndexDir::IdOf(std::string_view segment) noexcept {
  uint64_t hash = 14695981039346656037ULL;
  for (const auto c : segment) {
    hash = (hash ^ static_cast<uint8_t>(c)) * 1099511628211ULL;
  }
  return (hash >> 1) | (uint64_t{1} << 62);
}

std::string IndexDir::FileOf(std::string_view segment) {
  return irs::FileName(IdOf(segment), 0);
}

irs::FileTracker& IndexDir::Tracker(std::string_view segment) const {
  absl::MutexLock lock{&_state->trackers_mutex};
  auto& tracker = _state->trackers[segment];
  if (!tracker) {
    tracker =
      std::make_unique<irs::FileTracker>(Db(), Fs(), Root(), IdOf(segment));
  }
  return *tracker;
}

irs::FileSizes IndexDir::Sizes(std::string_view segment) const {
  auto& tracker = Tracker(segment);
  absl::MutexLock lock{&_state->trackers_mutex};
  if (tracker.OpenedFile() && !tracker.Written()) {
    tracker.Finish();
    if (tracker.Written()) {
      tracker.Disown();
      _state->sizes[segment] = tracker.Sizes();
    }
  }
  const auto it = _state->sizes.find(segment);
  return it == _state->sizes.end() ? irs::FileSizes{} : it->second;
}

void IndexDir::Adopt(std::string_view segment, irs::FileSizes sizes) const {
  absl::MutexLock lock{&_state->trackers_mutex};
  _state->sizes[segment] = sizes;
}

irs::format_utils::SegmentFileMeta IndexDir::Meta(
  std::string_view segment) const {
  const auto sizes = Sizes(segment);
  if (sizes.file == 0) {
    return {};
  }
  const auto name = FileOf(segment);
  return irs::format_utils::ReadSegmentFile(
    *Open(name, duckdb::MappedFileAccess::RANDOM), name, sizes);
}

bool IndexDir::HasColumns(std::string_view segment) const {
  return !Meta(segment).columns.empty();
}

uint64_t IndexDir::FileOffset(std::string_view segment, irs::StreamKey stream,
                              uint64_t offset) const {
  for (const auto& chunks : Meta(segment).streams) {
    if (chunks.key == stream) {
      return chunks.chunks[offset / irs::kChunkBytes] +
             offset % irs::kChunkBytes;
    }
  }
  SDB_ASSERT(false);
  return 0;
}

std::shared_ptr<const irs::Segment> IndexDir::OpenSegment(
  std::string_view segment) const {
  const auto sizes = Sizes(segment);
  if (sizes.file == 0) {
    return nullptr;
  }
  return std::make_shared<const irs::Segment>(
    Directory(), 0,
    irs::SegmentFiles{.id = IdOf(segment), .files = {{.sizes = sizes}}});
}

std::shared_ptr<const irs::SegmentIndex> IndexDir::OpenIndex(
  std::string_view segment) const {
  auto opened = OpenSegment(segment);
  if (!opened) {
    return std::make_shared<const irs::SegmentIndex>();
  }
  const auto* index = &opened->Index();
  return {std::move(opened), index};
}

std::shared_ptr<const irs::SegmentIndex> IndexDir::CommitNorms(
  std::string_view segment, const irs::WrittenNorms& norms) const {
  irs::IndexWriter idx{Tracker(segment)};
  idx.Commit(norms);
  return OpenIndex(segment);
}

irs::SegmentNorms IndexDir::OpenNorms(std::string_view segment,
                                      duckdb::FileSystem& whole) const {
  const auto meta = Meta(segment);
  uint64_t size = 0;
  for (const auto& stream : meta.streams) {
    if (stream.key.kind == irs::StreamKind::Nrm) {
      for (size_t i = 0; i != stream.chunks.size(); ++i) {
        SDB_ENSURE(stream.chunks[i] == i * irs::kChunkBytes,
                   "the norms do not lie at the start of their file");
      }
      size = stream.size;
    }
  }
  irs::IdxFooter footer;
  irs::format_utils::ReadMetaBlob(
    FileOf(segment), meta.index, [&](duckdb::BinaryDeserializer& in) {
      footer = irs::ReadIdxMeta(in, FileOf(segment), size);
    });
  return irs::SegmentNorms{
    whole.OpenInputFile(whole.JoinPath(Root(), FileOf(segment)),
                        duckdb::MappedFileAccess::RANDOM),
    footer.norms};
}

void IndexDir::RewriteFooter(
  std::string_view segment,
  absl::FunctionRef<void(irs::format_utils::SegmentFileMeta&)> mutate) const {
  const auto sizes = Sizes(segment);
  const auto name = FileOf(segment);
  auto meta = Meta(segment);
  std::string data(sizes.file - sizes.footer - irs::format_utils::kFooterCrcLen,
                   '\0');
  {
    const auto in = Open(name, duckdb::MappedFileAccess::RANDOM);
    duckdb::InputFileReader reader{*in};
    reader.ReadData(reinterpret_cast<irs::byte_type*>(data.data()),
                    data.size());
  }
  mutate(meta);
  const auto staged = absl::StrCat(name, ".footer");
  uint32_t footer = 0;
  {
    auto out = Create(staged);
    footer = irs::format_utils::WriteSegmentFile(
      *out, meta.data_crc32c, meta.streams, meta.columns, meta.index);
    out->Close();
  }
  const auto footer_bytes = ReadWhole(staged);
  Remove(staged);
  Remove(name);
  auto out = Create(name);
  out->WriteData(reinterpret_cast<const irs::byte_type*>(data.data()),
                 data.size());
  out->WriteData(footer_bytes.data(), footer_bytes.size());
  Adopt(segment, {.file = out->Position(), .footer = footer});
  out->Close();
}

irs::ColFooter IndexDir::ColumnMetas(std::string_view segment) const {
  irs::ColFooter footer;
  const auto meta = Meta(segment);
  if (meta.columns.empty()) {
    return footer;
  }
  irs::format_utils::ReadMetaBlob(
    FileOf(segment), meta.columns, [&](duckdb::BinaryDeserializer& in) {
      in.Set<duckdb::DatabaseInstance&>(Db());
      in.ReadOptionalList(
        irs::kColFieldColumns, "columns",
        [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
          list.ReadObject([&](duckdb::BinaryDeserializer& obj) {
            footer.columns.emplace_back(irs::DeserializeColumnMeta(obj));
          });
        });
      in.ReadOptionalList(
        irs::kColFieldRowGroupStarts, "row_group_starts",
        [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
          footer.row_group_starts.push_back(list.ReadElement<uint64_t>());
        });
      in.Unset<duckdb::DatabaseInstance>();
    });
  return footer;
}

void IndexDir::RewriteColumns(
  std::string_view segment,
  absl::FunctionRef<void(irs::ColFooter&)> mutate) const {
  auto footer = ColumnMetas(segment);
  mutate(footer);
  RewriteFooter(segment, [&](irs::format_utils::SegmentFileMeta& meta) {
    meta.columns = irs::format_utils::WriteMetaBlob(
      [&](duckdb::BinarySerializer& out) { irs::WriteColMeta(out, footer); });
  });
}

size_t IndexDir::RemoveReleased() const {
  const auto before = Files();
  irs::RemoveReleased(Fs(), Root(), *Released());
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

}  // namespace tests
