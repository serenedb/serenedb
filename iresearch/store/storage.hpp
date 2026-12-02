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
#include <absl/functional/any_invocable.h>
#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <cstdint>
#include <duckdb/common/allocator.hpp>
#include <duckdb/common/file_system.hpp>
#include <duckdb/common/numeric_utils.hpp>
#include <duckdb/common/query_context.hpp>
#include <duckdb/common/serializer/buffered_file_writer.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/storage/external_file_cache/external_file_cache.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/index/file_names.hpp"
#include "iresearch/utils/noncopyable.hpp"

namespace irs {

class ReleasedSegments {
 public:
  using Released = absl::AnyInvocable<void() const noexcept>;
  using Dropped = absl::AnyInvocable<void(std::vector<std::string>) noexcept>;

  void Acquire() noexcept { _held.fetch_add(1, std::memory_order_relaxed); }
  void Release(std::vector<std::string> files);

  std::vector<std::string> Take();
  void Return(std::vector<std::string> files);
  bool Empty() const;
  void Close();
  void Drop(Dropped dropped);
  void OnRelease(Released released);

 private:
  std::atomic<uint64_t> _held{0};
  mutable absl::Mutex _mutex;
  std::vector<std::string> _files ABSL_GUARDED_BY(_mutex);
  std::shared_ptr<const Released> _released ABSL_GUARDED_BY(_mutex);
  Dropped _dropped ABSL_GUARDED_BY(_mutex);
  bool _closed ABSL_GUARDED_BY(_mutex) = false;
};

class SegmentFileWriter : private util::Noncopyable {
 public:
  SegmentFileWriter(duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
                    std::string path);
  ~SegmentFileWriter();

  duckdb::DatabaseInstance& Db() const noexcept { return _db; }
  const std::string& Path() const noexcept { return _path; }
  bool Finished() const noexcept { return !_file; }
  std::span<const StreamChunks> Streams() const noexcept { return _streams; }

  std::unique_ptr<duckdb::BufferedFileWriter> Open(StreamKey key);
  void Close(StreamKey key, duckdb::BufferedFileWriter& out);
  duckdb::shared_ptr<duckdb::InputFile> Read(StreamKey key);
  void SetColumns(std::string meta) noexcept { _columns = std::move(meta); }
  void SetIndex(std::string meta) noexcept { _index = std::move(meta); }
  bool HasColumns() const noexcept { return !_columns.empty(); }
  bool HasIndex() const noexcept { return !_index.empty(); }
  FileSizes Finish();

 private:
  friend class ChunkWriter;

  duckdb::AllocatedData AllocateChunk();
  void AppendChunk(size_t stream, duckdb::const_data_ptr_t data, uint64_t size,
                   uint32_t crc32c);
  void Append(duckdb::const_data_ptr_t data, uint64_t size, uint32_t crc32c)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  void Pad() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);

  duckdb::DatabaseInstance& _db;
  duckdb::FileSystem& _fs;
  std::string _path;
  absl::Mutex _mutex;
  std::unique_ptr<duckdb::FileWriter> _file;
  std::vector<StreamChunks> _streams;
  std::vector<bool> _open;
  std::string _columns;
  std::string _index;
  uint64_t _written ABSL_GUARDED_BY(_mutex) = 0;
  uint32_t _crc ABSL_GUARDED_BY(_mutex) = 0;
};

class FileTracker : private util::Noncopyable {
 public:
  FileTracker(duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
              std::string_view root, uint64_t id, uint64_t number = 0,
              std::shared_ptr<ReleasedSegments> released = nullptr);
  ~FileTracker();

  duckdb::DatabaseInstance& Db() const noexcept { return _db; }
  duckdb::FileSystem& Fs() const noexcept { return _fs; }
  std::string_view Root() const noexcept { return _root; }
  uint64_t Id() const noexcept { return _id; }
  uint64_t Number() const noexcept { return _number; }
  std::string Name() const { return FileName(_id, _number); }
  std::string Path() const;
  bool Written() const noexcept { return _sizes.file != 0; }
  const FileSizes& Sizes() const noexcept { return _sizes; }
  uint64_t Bytes() const noexcept { return _sizes.file; }

  SegmentFileWriter& File();
  SegmentFileWriter* OpenedFile() const noexcept { return _file.get(); }
  void Finish();
  void Remove() noexcept;
  void Disown() noexcept { _created = false; }

 private:
  duckdb::DatabaseInstance& _db;
  duckdb::FileSystem& _fs;
  std::string _root;
  uint64_t _id;
  uint64_t _number;
  std::shared_ptr<ReleasedSegments> _released;
  std::unique_ptr<SegmentFileWriter> _file;
  FileSizes _sizes;
  bool _created = false;
};

duckdb::unique_ptr<duckdb::FileHandle> OpenWhole(duckdb::FileSystem& fs,
                                                 const std::string& path);

template<typename Bytes>
Bytes ReadWhole(duckdb::QueryContext context, duckdb::FileSystem& fs,
                const std::string& path) {
  const auto handle = OpenWhole(fs, path);
  Bytes bytes(duckdb::NumericCast<size_t>(handle->GetFileSize()),
              typename Bytes::value_type{});
  if (!bytes.empty()) {
    handle->Read(context, bytes.data(), bytes.size(), 0);
    return bytes;
  }
  typename Bytes::value_type buffer[4096];
  while (const auto read = handle->Read(context, buffer, sizeof(buffer))) {
    bytes.append(buffer, static_cast<size_t>(read));
  }
  return bytes;
}

inline constexpr std::string_view kReplacingSuffix = ".tmp";

void WriteWhole(duckdb::FileSystem& fs, const std::string& path,
                std::string_view content, bool durable);
void WriteWhole(duckdb::FileSystem& fs, const std::string& path,
                absl::FunctionRef<void(duckdb::FileHandle&)> write,
                bool durable);

bool RemoveIndexFiles(duckdb::FileSystem& fs, std::string_view root,
                      std::span<const std::string> names);

void RemoveReleased(duckdb::FileSystem& fs, std::string_view root,
                    ReleasedSegments& released);

struct FileStream {
  size_t file = 0;
  const StreamChunks* stream = nullptr;
};

struct StreamRange {
  field_id field = StreamKey{}.field;
  size_t file = 0;
  uint64_t offset = 0;
  uint64_t size = 0;
};

struct StreamView {
  const StreamRange* Find(field_id field) const noexcept;
  uint64_t Base(field_id field) const noexcept {
    const auto* range = Find(field);
    return range ? range->offset : 0;
  }

  duckdb::shared_ptr<duckdb::InputFile> file;
  std::vector<StreamRange> ranges;
};

StreamView OpenStreams(
  duckdb::DatabaseInstance& db,
  std::span<const duckdb::shared_ptr<duckdb::InputFile>> files,
  std::span<const FileStream> streams, std::string_view name);

}  // namespace irs
