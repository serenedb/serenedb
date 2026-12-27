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

#include <absl/synchronization/mutex.h>

#include "iresearch/common/atomic.hpp"
#include "iresearch/common/compressed_file_system.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/query_context.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_buffer_manager.hpp"
#include "iresearch/formats/block_codecs.hpp"
#include "iresearch/formats/row_ranges.hpp"
#include "iresearch/formats/row_remote.hpp"
#include "iresearch/storage/statistics/node_statistics.hpp"

namespace duckdb {

inline std::unique_ptr<NodeStatistics> EstimateRows(idx_t file_size,
                                                    idx_t bytes_per_row) {
  return std::make_unique<NodeStatistics>(
    std::max<idx_t>(file_size / std::max<idx_t>(bytes_per_row, 1), 1));
}

class FileRowSource : public RowSource {
 public:
  static constexpr idx_t STREAM_CHUNK_BYTES = idx_t(1) << 21;
  static constexpr idx_t STREAM_AHEAD_CHUNKS = 2;

  FileRowSource(CSVBufferManager& manager, idx_t size,
                optional_ptr<std::atomic<idx_t>> bytes_read,
                TaskScheduler& scheduler);
  ~FileRowSource() override;

  idx_t Read(char* data, idx_t count, idx_t offset) const override;
  bool Viewable() const override { return stream && in_order; }
  idx_t View(idx_t offset, idx_t want,
             std::vector<RowView>& views) const override;
  void Release(idx_t position) override;
  void IgnoreChecksums() override;
  optional_idx End() const override { return manager.KnownEnd(); }

 public:
  CSVBufferManager& manager;
  const idx_t size;
  optional_ptr<std::atomic<idx_t>> bytes_read;
  idx_t released = 0;
  bool in_order = false;

 private:
  friend class StreamAheadTask;

  struct StreamChunk {
    idx_t offset;
    idx_t size;
    std::shared_ptr<RowBuffer> owner;
    const char* data;
  };

  void Produce() const;
  void ProduceAhead(idx_t until) const
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(ahead_lock);
  void Restart(idx_t offset) const ABSL_EXCLUSIVE_LOCKS_REQUIRED(ahead_lock);

  const bool stream;
  TaskScheduler& scheduler;
  mutable absl::Mutex ahead_lock;
  mutable std::vector<StreamChunk> chunks ABSL_GUARDED_BY(ahead_lock);
  mutable idx_t first_chunk ABSL_GUARDED_BY(ahead_lock) = 0;
  mutable idx_t produced_to ABSL_GUARDED_BY(ahead_lock) = 0;
  mutable idx_t wanted_to ABSL_GUARDED_BY(ahead_lock) = 0;
  mutable bool started ABSL_GUARDED_BY(ahead_lock) = false;
  mutable bool producing ABSL_GUARDED_BY(ahead_lock) = false;
  mutable bool ended ABSL_GUARDED_BY(ahead_lock) = false;
  mutable ErrorData error ABSL_GUARDED_BY(ahead_lock);
  mutable std::unique_ptr<TaskExecutor> executor;
};

static constexpr idx_t MAPPED_FILE_MIN_BYTES = idx_t(1) << 21;

std::unique_ptr<MemoryMappedFile> MapForReading(ClientContext& context,
                                                const std::string& path,
                                                bool on_disk, idx_t size,
                                                idx_t tail);

class MemoryRowSource : public RowSource {
 public:
  MemoryRowSource(std::shared_ptr<RowBuffer> buffer, const char* data,
                  idx_t size);

  idx_t Read(char* data, idx_t count, idx_t offset) const override;
  optional_idx End() const override { return size; }
  RowMemory Memory() const override { return {buffer, data}; }

 private:
  std::shared_ptr<RowBuffer> buffer;
  const char* data;
  idx_t size;
};

class MappedRowSource : public RowSource {
 public:
  static std::shared_ptr<MappedRowSource> Open(ClientContext& context,
                                               FileHandle& handle,
                                               const std::string& path,
                                               idx_t size);

  explicit MappedRowSource(std::shared_ptr<MemoryMappedFile> mapping,
                           QueryContext context = QueryContext(),
                           optional_ptr<FileHandle> handle = nullptr);

  idx_t Read(char* data, idx_t count, idx_t offset) const override;
  optional_idx End() const override { return size; }
  RowMemory Memory() const override { return {buffer, data}; }
  void Want(idx_t begin, idx_t end) override;
  void ReadInPlace(idx_t begin, idx_t end) override;
  void Done(idx_t begin, idx_t end) override;
  const std::shared_ptr<MemoryMappedFile>& Mapping() const { return mapping; }

 private:
  void Fetch(idx_t begin, idx_t end) const;
  void Report(idx_t begin, idx_t end) const;

  std::shared_ptr<MemoryMappedFile> mapping;
  QueryContext context;
  mutable optional_ptr<FileHandle> handle;
  std::shared_ptr<RowBuffer> buffer;
  const char* data;
  idx_t size;
  mutable std::atomic<idx_t> wanted_to{0};
  mutable std::atomic<idx_t> reported_to{0};
};

idx_t ReadUpTo(FileHandle& handle, data_ptr_t target, idx_t size,
               QueryContext context = {});
idx_t ReadFileToEnd(ClientContext& context, FileHandle& handle,
                    const std::string& path, Allocator& allocator,
                    AllocatedData& data, idx_t file_size, idx_t padding,
                    idx_t max_size = std::numeric_limits<idx_t>::max());
std::shared_ptr<RowSource> ReadWholeFile(ClientContext& context,
                                         FileHandle& handle,
                                         const std::string& path);

class PiecedRowSource : public RowSource {
 public:
  static std::shared_ptr<PiecedRowSource> Open(
    ClientContext& context, const std::string& path,
    const FileCompressionType& compression, bool on_disk, idx_t size);
  PiecedRowSource(std::shared_ptr<MemoryMappedFile> mapping,
                  CompressedFileSystem& compressed,
                  std::vector<PieceSpan> pieces);

  idx_t Read(char* data, idx_t count, idx_t offset) const override;
  std::unique_ptr<RowSourceCursor> Cursor() override;
  idx_t PieceStart(idx_t offset) const override;
  optional_idx End() const override { return size; }
  idx_t Size() const { return size; }
  idx_t PieceIndex(idx_t offset) const;

 private:
  friend class PiecedRowCursor;

  std::shared_ptr<MemoryMappedFile> mapping;
  CompressedFileSystem& compressed;
  std::vector<PieceSpan> pieces;
  const_data_ptr_t data;
  idx_t size;
  mutable BlockCodecPool<PieceDecompressor> decompressors;
};

class RowInput {
 public:
  static constexpr idx_t HOST_STREAM_BYTES = 1 << 21;
  static constexpr idx_t STREAM_BYTES = 1 << 23;

  static idx_t StreamBytes(bool host_stream) {
    return host_stream ? HOST_STREAM_BYTES : STREAM_BYTES;
  }

  RowInput(ClientContext& context, CSVBufferManager& manager,
           const std::string& path, bool utf8,
           optional_ptr<std::atomic<idx_t>> bytes_read);

  static std::shared_ptr<RowSource> HostStream(ClientContext& context,
                                               const CSVFileHandle& handle,
                                               const std::string& path,
                                               bool utf8);

  RowSource& Rows() const {
    if (host_stream) {
      return *host_stream;
    }
    if (pieced) {
      return *pieced;
    }
    if (mapped) {
      return *mapped;
    }
    if (remote) {
      return *remote;
    }
    return *file;
  }
  void ReadInOrder() {
    if (file) {
      file->in_order = true;
    }
  }

 public:
  std::shared_ptr<RowSource> host_stream;
  std::shared_ptr<PiecedRowSource> pieced;
  std::shared_ptr<MappedRowSource> mapped;
  std::shared_ptr<RemoteRowSource> remote;
  std::unique_ptr<FileRowSource> file;
  bool stream;
  idx_t size;
};

class ScanFile {
 public:
  ScanFile(ClientContext& context, OpenFileInfo file,
           std::shared_ptr<CSVBufferManager> manager);

  const std::string& Path() const { return file.path; }
  RowSource& Rows() const { return input->Rows(); }
  bool Stream() const { return input->stream; }
  bool CanReopen() const;
  bool HostStream() const { return input->host_stream != nullptr; }
  idx_t Size() const { return input->size; }
  idx_t FileSize() const;
  void ReadInOrder();
  void Consume(idx_t bytes) { consumed += bytes; }
  void Rewind() { consumed = 0; }
  double Progress() const;

 public:
  OpenFileInfo file;
  idx_t skipped = 0;

 private:
  std::shared_ptr<CSVBufferManager> manager;
  std::unique_ptr<RowInput> input;
  std::atomic<idx_t> consumed{0};
};

}  // namespace duckdb
