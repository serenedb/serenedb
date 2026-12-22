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

#include <atomic>
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/memory_mapped_file.hpp"
#include "iresearch/io/files/buffered_file_writer.hpp"
#include "iresearch/formats/column/internal/write_context.hpp"
#include "iresearch/formats/flush_state.hpp"
#include "iresearch/formats/utils.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/docs_mask/doc_removal.hpp"
#include "iresearch/index/merge/writer.hpp"
#include "iresearch/index/segment/segment.hpp"
#include "iresearch/index/segment/meta.hpp"
#include "iresearch/index/segment/session.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/index/segment/writer.hpp"
#include "iresearch/io/cache/input_file_reader.hpp"
#include "iresearch/index/files.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/index/compaction_policy.hpp"
#include "iresearch/utils/string/string.hpp"
#include <memory>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "tests/iresearch/host.hpp"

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

struct IndexOptions {
  irs::SegmentWriterOptions Writer() const noexcept {
    return {
      .scorer = scorer,
      .field_options = fields.get(),
      .workers = workers,
      .sort = sort.get(),
      .codecs = codecs,
    };
  }

  irs::ScorerPtr scorer = nullptr;
  const irs::Workers* workers = nullptr;
  std::shared_ptr<const irs::IndexFieldOptions> fields = FieldOptions();
  irs::SegmentLimits limits;
  std::shared_ptr<const std::vector<irs::SortKey>> sort;
  irs::CodecPolicy codecs;
};

irs::WrittenSegment MakeSegment(
  uint64_t id, uint32_t docs, uint32_t live, uint64_t bytes,
  std::unique_ptr<const irs::SegmentReader> columns = nullptr);

class EmptySegment final : private irs::WrittenSegment,
                           public irs::SegmentView {
 public:
  explicit EmptySegment(uint32_t docs);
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
               const irs::MergeProgress& progress);
  Reader Reopen(
    const std::shared_ptr<const irs::SegmentDirectory>& directory) const;

 private:
  void Rebuild();

  std::vector<irs::WrittenSegment> _segments;
  std::vector<irs::SegmentView> _views;
};

class IndexDir {
 public:
  explicit IndexDir(std::string_view root, Host& host = Host::Get());
  IndexDir(duckdb::FileSystem& fs, std::string_view root);
  IndexDir(duckdb::BufferManager& buffers, duckdb::FileSystem& fs,
           duckdb::MemoryFileSystem& scratch, std::string_view root);

  std::unique_ptr<duckdb::BufferedFileWriter> Create(
    std::string_view name) const;
  std::shared_ptr<duckdb::InputFile> Open(
    std::string_view name, duckdb::MappedFileAccess access) const;
  irs::bstring ReadWhole(std::string_view name) const;
  bool Has(std::string_view name) const;
  bool Remove(std::string_view name) const;
  void Rename(std::string_view src, std::string_view dst) const;
  void Sync(std::span<const std::string_view> names) const;
  void Compact(std::string_view name) const;
  std::vector<std::string> Files() const;

  duckdb::BufferManager& Buffers() const noexcept {
    return Directory()->Buffers();
  }
  duckdb::FileSystem& Fs() const noexcept { return _state->fs; }
  const std::string& Root() const noexcept { return _state->root; }
  StorageKind Kind() const noexcept { return _state->kind; }
  const std::shared_ptr<irs::ReleasedSegments>& Released() const noexcept {
    return _state->segments->released;
  }
  irs::FileTracker& Tracker(std::string_view segment) const;
  irs::SegmentFiles Written(std::string_view segment) const;
  void Seal(std::string_view segment,
            irs::format_utils::MetaWriter parts) const;
  void Seal(std::string_view segment, const irs::SegmentReader& columns,
            const irs::SegmentMeta& index = {}) const;
  void Seal(std::string_view segment, const irs::SegmentMeta& meta) const;
  irs::SegmentMeta ReadMeta(std::string_view segment) const;
  std::unique_ptr<irs::SegmentReader> OpenIndex(std::string_view segment) const;
  std::unique_ptr<irs::SegmentReader> CommitNorms(
    std::string_view segment, irs::WrittenNorms norms) const;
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
               const irs::MergeProgress& progress = {}) const;
  size_t Merge(std::span<const irs::SegmentView* const> candidates,
               const IndexOptions& options = {},
               const irs::MergeProgress& progress = {}) const;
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
    State(duckdb::BufferManager& buffers, duckdb::FileSystem& fs,
          duckdb::MemoryFileSystem& scratch, std::string root, StorageKind kind,
          std::shared_ptr<Segments> segments, bool owner);
    ~State();

    duckdb::FileSystem& fs;
    std::string root;
    StorageKind kind;
    bool owner;
    std::shared_ptr<Segments> segments;

    std::shared_ptr<const irs::SegmentDirectory> directory;
    absl::Mutex trackers_mutex;
    irs::containers::FlatHashMap<std::string, std::unique_ptr<irs::FileTracker>>
      trackers ABSL_GUARDED_BY(trackers_mutex);
  };

  std::shared_ptr<State> _state;
};

class WriteScratch {
 public:
  explicit WriteScratch(std::string_view root, Host& host = Host::Get());
  WriteScratch(const WriteScratch&) = delete;
  WriteScratch& operator=(const WriteScratch&) = delete;

  irs::WriteContext& Ctx() noexcept { return _ctx; }

 private:
  IndexDir _dir;
  irs::ColFileWriter _file;
  irs::WriteContext _ctx;
};

}  // namespace tests
