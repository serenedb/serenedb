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

#include <exception>
#include <mutex>
#include <span>
#include <string>
#include <string_view>

#include "iresearch/io/files/compressed_file_system.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "server/formats/copy/async_file_writer.hpp"
#include "server/formats/copy/written_file.hpp"
#include "server/function/copy_function.hpp"

namespace duckdb {

class CopyFileWriter {
 public:
  static constexpr idx_t MAX_QUEUED_BYTES = idx_t(32) << 20;

  class Batch final : public WriteStream {
   public:
    explicit Batch(CopyFileWriter& writer);
    Batch(const Batch&) = delete;
    Batch& operator=(const Batch&) = delete;
    ~Batch() override;

    using WriteStream::WriteData;
    void WriteData(std::unique_ptr<AsyncWritePayload> payload);
    idx_t GetTotalWritten() const {
      return writer.written.load(std::memory_order_relaxed);
    }
    void Finish();

   protected:
    void Overflow(const_data_ptr_t buffer, idx_t write_size) override;

   private:
    [[noreturn]] void Fail();

    CopyFileWriter& writer;
    std::unique_lock<absl::Mutex> guard;
    std::unique_ptr<AsyncFileWriter::BatchGuard> file_batch;
  };

  CopyFileWriter(ClientContext& context, const std::string& path,
                 const FileCompressionType& compression,
                 irs::TrackedString separator,
                 std::optional<int64_t> level = std::nullopt,
                 bool async_local_writes = false);
  CopyFileWriter(ClientContext& context, FileSystem& fs,
                 const std::string& path,
                 const FileCompressionType& compression,
                 irs::TrackedString separator,
                 std::optional<int64_t> level = std::nullopt,
                 bool async_local_writes = false);

  bool Pieced() const { return pieced != nullptr; }
  void WriteFrame(std::string_view bytes);
  std::unique_ptr<CompressedPiece> Compress(
    std::span<const std::span<const data_t>> rows,
    std::unique_ptr<PieceCompressor>& compressor) const;
  void WriteRows(std::unique_ptr<CompressedPiece> rows);
  void WriteRows(irs::TrackedVector<std::unique_ptr<AsyncWritePayload>> rows);
  Batch StartBatch() { return Batch(*this); }
  bool OverwritesInPlace();
  void Overwrite(const_data_ptr_t data, idx_t size, idx_t offset);
  idx_t FileSize();
  void SetWrittenStatistics(CopyFunctionFileStatistics& statistics) {
    written_stats = statistics;
  }
  optional_ptr<CopyFunctionFileStatistics> WrittenStatistics() const {
    return written_stats;
  }
  void AddRows(idx_t count) {
    rows.fetch_add(count, std::memory_order_relaxed);
  }
  idx_t Close();

 private:
  struct QueuedWrite {
    std::span<const data_t> bytes;
    std::unique_ptr<AsyncWritePayload> owner;
  };

  void AwaitWriter();
  void AwaitIdle();
  void Separate();
  void Enqueue(std::span<const data_t> bytes,
               std::unique_ptr<AsyncWritePayload> owner = nullptr);
  void EnqueuePiece(const CompressedPiece& piece,
                    std::unique_ptr<AsyncWritePayload> owner = nullptr);
  void Drain(std::unique_lock<absl::Mutex>& guard);
  void Write(std::unique_lock<absl::Mutex>& guard);

  absl::Mutex lock;
  const std::unique_ptr<PiecedFile> pieced;
  const bool stream_compressed;
  bool writing = false;
  bool wrote_rows = false;
  std::unique_ptr<AsyncFileWriter> file;
  std::unique_ptr<PieceCompressor> compressor;
  std::unique_ptr<CompressedPiece> separator_piece;
  const irs::TrackedString separator;
  irs::TrackedVector<QueuedWrite> queued;
  irs::TrackedVector<QueuedWrite> taken;
  idx_t queued_bytes = 0;
  std::atomic<idx_t> written{0};
  std::atomic<idx_t> rows{0};
  optional_ptr<CopyFunctionFileStatistics> written_stats;
  std::exception_ptr error;
};

class CopyFileGlobalState : public GlobalFunctionData {
 public:
  virtual CopyFileWriter& File() = 0;
};

void SetCopyFileCallbacks(CopyFunction& function);

}  // namespace duckdb
