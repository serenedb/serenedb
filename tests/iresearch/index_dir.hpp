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

#pragma once

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <absl/functional/function_ref.h>

#include <atomic>
#include <duckdb/common/file_system.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/memory_mapped_file.hpp>
#include <duckdb/common/serializer/buffered_file_writer.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/storage/external_file_cache/input_file_reader.hpp>
#include <iresearch/formats/column/col_writer.hpp>
#include <iresearch/formats/column/internal/write_context.hpp>
#include <iresearch/formats/flush_state.hpp>
#include <iresearch/formats/format_utils.hpp>
#include <iresearch/formats/index/index_writer.hpp>
#include <iresearch/index/column_info.hpp>
#include <iresearch/index/doc_removal.hpp>
#include <iresearch/index/merge_writer.hpp>
#include <iresearch/index/segment.hpp>
#include <iresearch/index/segment_meta.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/index/segment_writer.hpp>
#include <iresearch/store/storage.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/index_utils.hpp>
#include <iresearch/utils/string.hpp>
#include <functional>
#include <memory>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace tests {

enum class StorageKind : uint8_t {
  Local,
  Memory,
  Remote,
};

std::shared_ptr<const irs::IndexFieldOptions> FieldOptions(
  irs::ColumnOptionsProvider columns = {},
  uint32_t row_group_size = DEFAULT_ROW_GROUP_SIZE,
  irs::AnnFieldsByColumn anns = {}, irs::NormColumnIdProvider norms = {});

using PartWriter = std::function<void(duckdb::BinarySerializer&)>;

struct WrittenParts {
  PartWriter columns;
  PartWriter index;
};

struct WrittenFile {
  uint64_t file = 0;
  PartWriter meta;
};

class SegmentTracker final : public irs::FileTracker {
 public:
  using irs::FileTracker::FileTracker;

  WrittenParts& Meta() noexcept { return _meta; }

 private:
  WrittenParts _meta;
};

PartWriter ColumnsPart(duckdb::DatabaseInstance& db,
                       const irs::SegmentFileSizes& sizes,
                       const irs::SegmentColumns& columns);

PartWriter IndexPart(irs::IndexMeta meta);

class ColWriter {
 public:
  ColWriter(duckdb::DatabaseInstance& db, SegmentTracker& tracker,
            irs::WriteTier tier = irs::WriteTier::Flush);

  irs::ColumnWriter& OpenColumn(irs::field_id id, duckdb::LogicalType type) {
    return _writer.OpenColumn(id, std::move(type));
  }
  irs::ColumnWriter& OpenColumn(irs::field_id id, duckdb::LogicalType type,
                                irs::ColumnWriterOptions options) {
    return _writer.OpenColumn(id, std::move(type), options);
  }
  void SetFieldOptions(const irs::IndexFieldOptions* options) noexcept {
    _writer.SetFieldOptions(options);
  }
  void SetDeferredSeal(bool deferred) noexcept {
    _writer.SetDeferredSeal(deferred);
  }
  void SetRowGroupStarts(std::vector<uint64_t> starts) noexcept {
    _writer.SetRowGroupStarts(std::move(starts));
  }
  bool Commit(uint64_t rows);
  bool Commit(uint64_t rows, absl::FunctionRef<bool()> progress);
  void Rollback() noexcept { _writer.Rollback(); }
  std::shared_ptr<const irs::SegmentColumns> TakeReader() noexcept {
    return std::move(_reader);
  }
  irs::WriteContext& WriteCtx() noexcept { return _writer.WriteCtx(); }
  operator irs::ColWriter&() noexcept { return _writer; }

 private:
  irs::ColWriter _writer;
  SegmentTracker& _tracker;
  std::shared_ptr<const irs::SegmentColumns> _reader;
};

void CommitIndex(SegmentTracker& tracker, irs::IndexWriter& index,
                 irs::PostingsInputs postings = {},
                 irs::WrittenNorms norms = {});

struct IndexOptions {
  irs::SegmentWriterOptions Writer() const noexcept {
    return {
      .scorer = scorer,
      .field_options = fields.get(),
      .workers = workers,
    };
  }

  irs::ScorerPtr scorer = nullptr;
  const irs::Workers* workers = nullptr;
  std::shared_ptr<const irs::IndexFieldOptions> fields = FieldOptions();
  irs::SegmentLimits limits;
};

irs::WrittenSegment MakeSegment(
  uint64_t id, irs::doc_id_t docs, irs::doc_id_t live, uint64_t bytes,
  std::unique_ptr<const irs::SegmentColumns> columns = nullptr);

class EmptySegment final : private irs::WrittenSegment,
                           public irs::SegmentView {
 public:
  explicit EmptySegment(irs::doc_id_t docs);
};

std::set<std::string> FilesOf(const irs::SegmentView& segment, uint8_t kinds);

class Reader {
 public:
  operator std::span<const irs::SegmentView>() const noexcept { return _views; }
  std::span<const irs::SegmentView> Segments() const noexcept { return _views; }
  std::span<const irs::WrittenSegment> Written() const noexcept {
    return _segments;
  }
  size_t size() const noexcept { return _views.size(); }
  bool empty() const noexcept { return _views.empty(); }
  const irs::SegmentView& operator[](size_t i) const noexcept {
    return _views[i];
  }
  auto begin() const noexcept { return _views.begin(); }
  auto end() const noexcept { return _views.end(); }
  uint64_t Docs() const noexcept;
  uint64_t LiveDocs() const noexcept;
  void Open() const;

  void Add(std::span<const irs::WrittenSegment> segments);
  void Remove(const irs::DocRemoval& removal);
  size_t Merge(const std::shared_ptr<const irs::SegmentDirectory>& directory,
               const irs::SegmentWriterOptions& options, uint64_t id,
               std::span<const irs::SegmentView* const> candidates,
               const irs::MergeWriter::FlushProgress& progress);
  Reader Reopen(
    const std::shared_ptr<const irs::SegmentDirectory>& directory) const;

 private:
  void Rebuild();

  std::vector<irs::WrittenSegment> _segments;
  std::vector<irs::SegmentView> _views;
};

class IndexDir {
 public:
  IndexDir(duckdb::DatabaseInstance& db, std::string_view root);
  IndexDir(duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
           std::string_view root);

  std::unique_ptr<duckdb::BufferedFileWriter> Create(
    std::string_view name) const;
  duckdb::shared_ptr<duckdb::InputFile> Open(
    std::string_view name, duckdb::MappedFileAccess access) const;
  irs::bstring ReadWhole(std::string_view name) const;
  bool Has(std::string_view name) const;
  bool Remove(std::string_view name) const;
  void Rename(std::string_view src, std::string_view dst) const;
  void Sync(std::span<const std::string_view> names) const;
  void Compact(std::string_view name) const;
  std::vector<std::string> Files() const;

  duckdb::DatabaseInstance& Db() const noexcept { return _state->db; }
  duckdb::FileSystem& Fs() const noexcept { return _state->fs; }
  const std::string& Root() const noexcept { return _state->root; }
  StorageKind Kind() const noexcept { return _state->kind; }
  const std::shared_ptr<irs::ReleasedSegments>& Released() const noexcept {
    return _state->segments->released;
  }
  SegmentTracker& Tracker(std::string_view segment) const;
  WrittenFile Sizes(std::string_view segment, uint8_t kind) const;
  void Adopt(std::string_view segment, uint8_t kind,
             const WrittenFile& written) const;
  std::unique_ptr<irs::SegmentIndex> OpenIndex(std::string_view segment) const;
  std::unique_ptr<irs::SegmentIndex> CommitNorms(std::string_view segment,
                                                 irs::WrittenNorms norms) const;
  size_t RemoveReleased() const;

  const std::shared_ptr<const irs::SegmentDirectory>& Directory()
    const noexcept {
    return _state->directory;
  }
  std::atomic_uint64_t& SegmentIds() const noexcept {
    return _state->segments->ids;
  }
  irs::SegmentSession Session(const IndexOptions& options = {}) const;
  void Commit(irs::SegmentSession& session) const;
  void Add(std::span<const irs::WrittenSegment> segments) const;
  void Remove(const irs::DocRemoval& removal) const;
  size_t Merge(const irs::CompactionPolicy& policy,
               const IndexOptions& options = {},
               const irs::MergeWriter::FlushProgress& progress = {}) const;
  size_t Merge(std::span<const irs::SegmentView* const> candidates,
               const IndexOptions& options = {},
               const irs::MergeWriter::FlushProgress& progress = {}) const;
  void Clear() const;
  Reader Read() const;

  IndexDir Over(duckdb::FileSystem& fs) const;
  IndexDir Reopen() const;

 private:
  struct Segments {
    std::shared_ptr<irs::ReleasedSegments> released =
      std::make_shared<irs::ReleasedSegments>();
    std::atomic_uint64_t ids{0};
    absl::Mutex mutex;
    Reader committed ABSL_GUARDED_BY(mutex);
  };

  struct State {
    State(duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
          std::string root, StorageKind kind,
          std::shared_ptr<Segments> segments, bool owner);
    ~State();

    duckdb::DatabaseInstance& db;
    duckdb::FileSystem& fs;
    std::string root;
    StorageKind kind;
    bool owner;
    std::shared_ptr<Segments> segments;

    std::shared_ptr<const irs::SegmentDirectory> directory;
    absl::Mutex trackers_mutex;
    irs::containers::FlatHashMap<std::string, std::unique_ptr<SegmentTracker>>
      trackers ABSL_GUARDED_BY(trackers_mutex);
  };

  std::shared_ptr<State> _state;
};

irs::SegmentMeta MetaOf(duckdb::DatabaseInstance& db,
                        const irs::SegmentFileSizes& sizes,
                        const PartWriter& columns, const PartWriter& index);

irs::ColumnsMeta ColumnsMetaOf(duckdb::DatabaseInstance& db, uint64_t size,
                               const PartWriter& columns);

irs::IndexMeta IndexMetaOf(duckdb::DatabaseInstance& db,
                           const irs::SegmentFileSizes& sizes,
                           const PartWriter& index);

std::string Serialized(const PartWriter& part);

class WriteScratch {
 public:
  WriteScratch(duckdb::DatabaseInstance& db, std::string_view root);
  WriteScratch(const WriteScratch&) = delete;
  WriteScratch& operator=(const WriteScratch&) = delete;

  irs::WriteContext& Ctx() noexcept { return _ctx; }

 private:
  IndexDir _dir;
  irs::format_utils::LazyOutput _out{irs::kColFile};
  irs::WriteContext _ctx;
};

}  // namespace tests
