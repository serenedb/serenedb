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

#include <memory>
#include <string>

#include "iresearch/io/files/async_write_queue.hpp"
#include "iresearch/io/files/file_system.hpp"

namespace duckdb {

class AsyncFileWriter {
 public:
  AsyncFileWriter(ClientContext& context, FileSystem& fs,
                  const std::string& path, const FileOpenFlags& flags,
                  bool local_in_place);
  ~AsyncFileWriter();
  AsyncFileWriter(const AsyncFileWriter&) = delete;
  AsyncFileWriter& operator=(const AsyncFileWriter&) = delete;

<<<<<<< HEAD
  void WriteData(const_data_ptr_t data, idx_t size);
  void WriteData(std::unique_ptr<AsyncWritePayload> payload);
=======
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
  void WaitAll();
  //! Help drain async writes when pending bytes exceed the current memory
  //! budget. No-op while a batch is open.
>>>>>>> origin/main
  void ApplyBackpressure();
  void Overwrite(const_data_ptr_t data, idx_t size, idx_t offset);
  bool OverwritesInPlace();
  idx_t GetPhysicalFileSize();
  void Close();

 private:
<<<<<<< HEAD
  class CopiedBytes;

  void Stage(const_data_ptr_t data, idx_t size);
  void WriteStaged();
  void WaitAll();
  void Abort() noexcept;

  ClientContext& context;
  std::unique_ptr<FileHandle> file;
  std::unique_ptr<AsyncWriteQueue> queue;
  std::unique_ptr<CopiedBytes> staged;
=======
  using ScheduleMode = ManagedAsyncWriteStreamQueue::ScheduleMode;

  //! Copy the provided bytes into owned storage and register them for
  //! asynchronous writing.
  void Overflow(const_data_ptr_t buffer, idx_t write_size) override;

  //! Register an owned buffer for writing, using the configured
  //! synchronous/asynchronous mode.
  void RegisterWrite(std::unique_ptr<AsyncWriteBuffer> buffer);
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
  void VerifyOpen();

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

 private:
  QueryContext context;
  ClientContext& client_context;
  FileSystem& fs;
  std::string path;
  bool local_in_place;
  //! Set once the handle has been closed or detached.
  bool finished = false;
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
>>>>>>> origin/main
  idx_t total_written = 0;
};

}  // namespace duckdb
