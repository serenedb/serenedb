////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <exception>

#include "iresearch/io/files/async_write_queue.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/query_context.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"

namespace duckdb {

class ClientContext;
class CopiedAsyncWriteBuffer;

//! WriteStream implementation that registers writes cheaply and drains them on
//! the async task scheduler. This is a logical stream writer: offsets are
//! assigned when writes are registered via GetTotalWritten(). Physical writes
//! may complete out of order when positional writes are supported;
//! WaitAll/Close complete the file. Calls into this writer must be externally
//! serialized; internal locking only coordinates with async drain tasks.
class AsyncFileWriter : public WriteStream,
                        private ManagedAsyncWriteStreamTarget {
 public:
  //! RAII handle that batches write registration. Finish() must be called on
  //! the normal path to leave the batch and start draining; scope exit only
  //! leaves the batch as exception cleanup.
  class BatchGuard {
   public:
    BatchGuard(const BatchGuard&) = delete;
    BatchGuard& operator=(const BatchGuard&) = delete;
    BatchGuard(BatchGuard&& other) noexcept;
    BatchGuard& operator=(BatchGuard&& other) = delete;
    ~BatchGuard();

   public:
    //! Leave the batch and apply the writer's normal post-batch
    //! scheduling/backpressure policy.
    void Finish();
    void Abandon();

   private:
    friend class AsyncFileWriter;

    explicit BatchGuard(AsyncFileWriter& writer);

   private:
    optional_ptr<AsyncFileWriter> writer;
  };

  //! Default file-open behavior for creating a write-locked output file.
  static const FileOpenFlags DEFAULT_OPEN_FLAGS;

 public:
  AsyncFileWriter(QueryContext context, FileSystem& fs, const std::string& path,
                  const FileOpenFlags& open_flags = DEFAULT_OPEN_FLAGS,
                  bool local_in_place = false);
  ~AsyncFileWriter() override;
  using WriteStream::Write;
  using WriteStream::WriteData;

 public:
  //! Transfer ownership of an existing write buffer and register it without
  //! copying.
  void WriteData(std::unique_ptr<AsyncWriteBuffer> buffer);

  //! Delay async task scheduling while the returned guard is alive.
  BatchGuard StartBatch() { return BatchGuard(*this); }
  //! Wait until all registered writes have reached the file handle, and rethrow
  //! any async write error.
  void WaitAll() { WaitAllInternal(BatchDrainMode::PRESERVE_BATCH); }
  //! Help drain async writes when pending bytes exceed the current memory
  //! budget. No-op while a batch is open.
  void ApplyBackpressure();
  //! Wait for all writes, then close the file handle.
  void Close();
  //! Discard pending writes, wait for running writes, and abandon the
  //! incomplete file write.
  void AbortWrite();
  void Overwrite(const_data_ptr_t buffer, idx_t size, idx_t offset);
  bool OverwritesInPlace();

  //! Wait for registered writes, then return the current size reported by the
  //! file handle.
  idx_t GetPhysicalFileSize();

 private:
  enum class FileWritePublicationState : uint8_t {
    //! The underlying file handle has not completed a close attempt.
    NOT_ATTEMPTED,
    //! The underlying file handle closed successfully.
    PUBLISHED,
    //! The underlying file handle threw while closing, so publication is
    //! unknown.
    UNKNOWN,
  };

  using BatchDrainMode = ManagedAsyncWriteStreamQueue::BatchDrainMode;
  using ScheduleMode = ManagedAsyncWriteStreamQueue::ScheduleMode;
  using SchedulePolicy = ManagedAsyncWriteStreamQueue::SchedulePolicy;

  //! Copy the provided bytes into owned storage and register them for
  //! asynchronous writing.
  void Overflow(const_data_ptr_t buffer, idx_t write_size) override;

  //! Register an owned buffer for writing, using the configured
  //! synchronous/asynchronous mode.
  void RegisterWrite(std::unique_ptr<AsyncWriteBuffer> buffer,
                     ScheduleMode schedule_mode = ScheduleMode::ALLOW);
  //! Register an owned buffer whose bytes were already counted in
  //! total_written.
  void RegisterStagedWrite(std::unique_ptr<AsyncWriteBuffer> buffer,
                           idx_t offset, ScheduleMode schedule_mode);
  //! Add a buffer with its assigned file offset to the configured sync/async
  //! write path.
  void RegisterWriteInternal(std::unique_ptr<AsyncWriteBuffer> buffer,
                             idx_t offset, ScheduleMode schedule_mode) {
    write_queue->RegisterWrite(std::move(buffer), offset, schedule_mode);
  }
  //! Write caller-owned bytes through the local staging buffer when async
  //! draining is disabled.
  void WriteDataSynchronously(data_ptr_t buffer, idx_t write_size);
  //! Copy caller-owned bytes into the writer after public error handling has
  //! run.
  void WriteDataInternal(const_data_ptr_t buffer, idx_t write_size);
  //! Adopt an owned write buffer after public error handling has run.
  void WriteDataInternal(std::unique_ptr<AsyncWriteBuffer> buffer);
  void Stage(const_data_ptr_t buffer, idx_t write_size);
  //! Move any staged copied bytes into the pending write queue.
  void SealCopiedBuffer(ScheduleMode schedule_mode = ScheduleMode::ALLOW);
  //! Enter a registration batch, delaying async draining until the batch is
  //! left.
  void BeginBatch() { write_queue->BeginBatch(); }
  //! Leave a registration batch without scheduling, blocking, or throwing.
  void LeaveBatch() noexcept { write_queue->LeaveBatch(); }
  //! Rethrow the first terminal stream error.
  void RethrowError() const;

  //! Return the file handle's write ordering contract.
  FileWriteMode GetWriteMode() override { return handle->GetWriteMode(); }
  //! Return whether this writer targets a local file-like handle.
  bool IsLocalFile() override;
  bool WritesMayBlock() override {
    return !(local_in_place && IsLocalFile()) && handle->WritesMayBlock();
  }
  //! Write bytes to the underlying file handle at the assigned logical stream
  //! offset.
  void Write(data_ptr_t buffer, idx_t size, idx_t offset) override;
  //! Write bytes to the underlying file handle's current position.
  void Write(data_ptr_t buffer, idx_t size) override;
  //! Surface an error thrown by an async drain task.
  void RethrowTaskError();
  //! Wait for scheduled writes, optionally restoring an active registration
  //! batch afterwards.
  void WaitAllInternal(BatchDrainMode batch_drain_mode);

 private:
  QueryContext context;
  ClientContext& client_context;
  FileSystem& fs;
  std::string path;
  bool local_in_place;
  //! Set once the handle has been closed or detached.
  bool finished = false;
  //! Result of the underlying file handle's close attempt.
  FileWritePublicationState publication_state =
    FileWritePublicationState::NOT_ATTEMPTED;
  std::unique_ptr<FileHandle> handle;
  //! Managed queue that owns stream scheduling, backpressure, and write
  //! coalescing.
  std::unique_ptr<ManagedAsyncWriteStreamQueue> write_queue;

  //! Copy staging buffer for small transient WriteData inputs. Only accessed by
  //! the registering thread.
  std::unique_ptr<CopiedAsyncWriteBuffer> copied_buffer;
  //! Logical file offset of the first byte in copied_buffer.
  idx_t copied_buffer_offset = 0;
  //! Logical stream position, including copied/staged/pending bytes. Updated by
  //! the registering thread.
  idx_t total_written = 0;
  //! First exception escaping a public write or close operation.
  std::exception_ptr first_error;
};

}  // namespace duckdb
