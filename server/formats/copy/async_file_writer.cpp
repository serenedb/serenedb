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

#include "server/formats/copy/async_file_writer.hpp"

#include <cstring>
#include <exception>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"

namespace duckdb {

const FileOpenFlags AsyncFileWriter::DEFAULT_OPEN_FLAGS = FileOpenFlags(
  FileOpenFlags::FILE_FLAGS_WRITE | FileOpenFlags::FILE_FLAGS_FILE_CREATE);

class CopiedAsyncWriteBuffer : public AsyncWriteBuffer {
 public:
  CopiedAsyncWriteBuffer(ClientContext& context, idx_t capacity_p)
    : data(BufferAllocator::Get(context).Allocate(capacity_p)),
      capacity(capacity_p) {}

  data_ptr_t Ptr() override { return data.get(); }

  idx_t Size() const override { return size; }

  idx_t Remaining() const { return capacity - size; }

  void Append(const_data_ptr_t buffer, idx_t append_size) {
    D_ASSERT(append_size <= Remaining());
    memcpy(data.get() + size, buffer, append_size);
    size += append_size;
  }

 private:
  AllocatedData data;
  idx_t capacity;
  idx_t size = 0;
};

static ClientContext& RequireClientContext(QueryContext context) {
  auto client_context = context.GetClientContext();
  if (!client_context) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("AsyncFileWriter requires a ClientContext"));
  }
  return *client_context;
}

AsyncFileWriter::AsyncFileWriter(QueryContext context_p, FileSystem& fs_p,
                                 const std::string& path_p,
                                 const FileOpenFlags& open_flags,
                                 bool local_in_place_p)
  : context(context_p),
    client_context(RequireClientContext(context_p)),
    fs(fs_p),
    path(path_p),
    local_in_place(local_in_place_p) {
  handle = fs.OpenFile(path, open_flags | FileLockType::WRITE_LOCK);

  try {
    ManagedAsyncWriteStreamTarget& target = *this;
    write_queue =
      std::make_unique<ManagedAsyncWriteStreamQueue>(client_context, target);
  } catch (...) {
    auto error = std::current_exception();
    try {
      handle->AbortWrite();
    } catch (...) {  // NOLINT
    }
    handle.reset();
    std::rethrow_exception(error);
  }
}

AsyncFileWriter::~AsyncFileWriter() {
  if (!finished && handle) {
    try {
      AbortWrite();
    } catch (...) {
    }
  }
}

AsyncFileWriter::BatchGuard::BatchGuard(AsyncFileWriter& writer_p)
  : writer(writer_p) {
  writer->BeginBatch();
}

AsyncFileWriter::BatchGuard::BatchGuard(BatchGuard&& other) noexcept
  : writer(other.writer) {
  other.writer = nullptr;
}

AsyncFileWriter::BatchGuard::~BatchGuard() {
  // We would call Finish() here, but that can throw, instead we assert it has
  // been called.
  D_ASSERT(std::uncaught_exceptions() || !writer);
  if (writer) {
    writer->LeaveBatch();
  }
}

void AsyncFileWriter::BatchGuard::Finish() {
  if (!writer) {
    return;
  }
  auto& writer_ref = *writer;
  writer = nullptr;
  auto apply_backpressure = !writer_ref.finished;
  writer_ref.LeaveBatch();
  if (apply_backpressure) {
    writer_ref.ApplyBackpressure();
  }
}

void AsyncFileWriter::BatchGuard::Abandon() {
  if (!writer) {
    return;
  }
  auto& writer_ref = *writer;
  writer = nullptr;
  writer_ref.LeaveBatch();
}

idx_t AsyncFileWriter::GetPhysicalFileSize() {
  WaitAll();
  return handle->GetFileSize();
}

void AsyncFileWriter::Overflow(const_data_ptr_t buffer, idx_t write_size) {
  RethrowError();
  try {
    WriteDataInternal(buffer, write_size);
  } catch (...) {
    first_error = std::current_exception();
    std::rethrow_exception(first_error);
  }
}

void AsyncFileWriter::WriteDataInternal(const_data_ptr_t buffer,
                                        idx_t write_size) {
  if (write_size == 0) {
    return;
  }
  RethrowTaskError();
  if (finished) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Cannot write to closed file \"", path, "\""));
  }
  if (!write_queue->IsAsync()) {
    WriteDataSynchronously(const_cast<data_ptr_t>(buffer), write_size);
    return;
  }

  // Caller-owned memory cannot outlive async scheduling, so even large const
  // inputs are copied before registration.
  if (write_size >= AsyncWriteConfig::COPIED_BUFFER_CAPACITY) {
    SealCopiedBuffer(ScheduleMode::DEFER);
    auto owned_buffer =
      std::make_unique<CopiedAsyncWriteBuffer>(client_context, write_size);
    owned_buffer->Append(buffer, write_size);
    RegisterWrite(std::move(owned_buffer));
    return;
  }

  idx_t offset = 0;
  while (offset < write_size) {
    std::unique_ptr<CopiedAsyncWriteBuffer> sealed_buffer;
    idx_t sealed_buffer_offset = 0;
    if (!copied_buffer) {
      copied_buffer_offset = total_written;
      copied_buffer = std::make_unique<CopiedAsyncWriteBuffer>(
        client_context, AsyncWriteConfig::COPIED_BUFFER_CAPACITY);
    }
    auto append_size =
      std::min(write_size - offset, copied_buffer->Remaining());
    copied_buffer->Append(buffer + offset, append_size);
    total_written += append_size;
    offset += append_size;
    if (copied_buffer->Remaining() == 0) {
      sealed_buffer_offset = copied_buffer_offset;
      sealed_buffer = std::move(copied_buffer);
    }
    if (sealed_buffer) {
      RegisterStagedWrite(std::move(sealed_buffer), sealed_buffer_offset);
    }
  }
}

void AsyncFileWriter::WriteData(std::unique_ptr<AsyncWriteBuffer> buffer) {
  RethrowError();
  try {
    WriteDataInternal(std::move(buffer));
  } catch (...) {
    first_error = std::current_exception();
    std::rethrow_exception(first_error);
  }
}

void AsyncFileWriter::WriteDataInternal(
  std::unique_ptr<AsyncWriteBuffer> buffer) {
  if (!buffer || buffer->Size() == 0) {
    return;
  }
  RethrowTaskError();
  if (finished) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Cannot write to closed file \"", path, "\""));
  }
  if (!write_queue->IsAsync()) {
    // Keep the no-async path buffered like BufferedFileWriter instead of
    // turning every owned buffer into a syscall.
    WriteDataSynchronously(buffer->Ptr(), buffer->Size());
    return;
  }
  SealCopiedBuffer(ScheduleMode::DEFER);
  RegisterWrite(std::move(buffer));
}

void AsyncFileWriter::RegisterWrite(std::unique_ptr<AsyncWriteBuffer> buffer,
                                    ScheduleMode schedule_mode) {
  RethrowTaskError();
  if (finished) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Cannot write to closed file \"", path, "\""));
  }

  auto write_size = buffer->Size();
  auto offset = total_written;
  total_written += write_size;
  RegisterWriteInternal(std::move(buffer), offset, schedule_mode);
}

void AsyncFileWriter::RegisterStagedWrite(
  std::unique_ptr<AsyncWriteBuffer> buffer, idx_t offset,
  ScheduleMode schedule_mode) {
  RethrowTaskError();
  if (finished) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Cannot write to closed file \"", path, "\""));
  }
  RegisterWriteInternal(std::move(buffer), offset, schedule_mode);
}

void AsyncFileWriter::RegisterWriteInternal(
  std::unique_ptr<AsyncWriteBuffer> buffer, idx_t offset,
  ScheduleMode schedule_mode) {
  write_queue->RegisterWrite(std::move(buffer), offset, schedule_mode);
}

void AsyncFileWriter::WriteDataSynchronously(data_ptr_t buffer,
                                             idx_t write_size) {
  auto copied_size = copied_buffer ? copied_buffer->Size() : 0;
  if (write_size >=
      2 * AsyncWriteConfig::COPIED_BUFFER_CAPACITY - copied_size) {
    idx_t copied_prefix = 0;
    if (copied_size > 0) {
      copied_prefix = copied_buffer->Remaining();
      D_ASSERT(copied_prefix <= write_size);
      copied_buffer->Append(buffer, copied_prefix);
      total_written += copied_prefix;
      SealCopiedBuffer(ScheduleMode::DEFER);
    }
    auto remaining_size = write_size - copied_prefix;
    if (remaining_size > 0) {
      auto remaining_offset = total_written;
      total_written += remaining_size;
      if (GetWriteMode() != FileWriteMode::SEQUENTIAL) {
        Write(buffer + copied_prefix, remaining_size, remaining_offset);
      } else {
        Write(buffer + copied_prefix, remaining_size);
      }
      write_queue->ResetNextOffset(total_written);
    }
    return;
  }

  idx_t input_offset = 0;
  while (input_offset < write_size) {
    std::unique_ptr<CopiedAsyncWriteBuffer> sealed_buffer;
    idx_t sealed_buffer_offset = 0;
    if (!copied_buffer) {
      copied_buffer_offset = total_written;
      copied_buffer = std::make_unique<CopiedAsyncWriteBuffer>(
        client_context, AsyncWriteConfig::COPIED_BUFFER_CAPACITY);
    }
    auto append_size =
      std::min(write_size - input_offset, copied_buffer->Remaining());
    copied_buffer->Append(buffer + input_offset, append_size);
    total_written += append_size;
    input_offset += append_size;
    if (copied_buffer->Remaining() == 0) {
      sealed_buffer_offset = copied_buffer_offset;
      sealed_buffer = std::move(copied_buffer);
    }
    if (sealed_buffer) {
      RegisterStagedWrite(std::move(sealed_buffer), sealed_buffer_offset);
    }
  }
}

void AsyncFileWriter::SealCopiedBuffer(ScheduleMode schedule_mode) {
  if (!copied_buffer || copied_buffer->Size() == 0) {
    return;
  }
  auto sealed_buffer_offset = copied_buffer_offset;
  auto sealed_buffer = std::move(copied_buffer);
  RegisterStagedWrite(std::move(sealed_buffer), sealed_buffer_offset,
                      schedule_mode);
}

AsyncFileWriter::BatchGuard AsyncFileWriter::StartBatch() {
  return BatchGuard(*this);
}

void AsyncFileWriter::BeginBatch() { write_queue->BeginBatch(); }

void AsyncFileWriter::LeaveBatch() noexcept { write_queue->LeaveBatch(); }

FileWriteMode AsyncFileWriter::GetWriteMode() { return handle->GetWriteMode(); }

bool AsyncFileWriter::WritesMayBlock() {
  return !(local_in_place && IsLocalFile()) && handle->WritesMayBlock();
}

bool AsyncFileWriter::IsLocalFile() {
  auto local_file = fs.IsLocalFileSystem();
  if (!local_file && handle) {
    try {
      local_file = handle->OnDiskFile();
    } catch (...) {
      local_file = false;
    }
  }
  return local_file;
}

void AsyncFileWriter::Write(data_ptr_t buffer, idx_t size, idx_t offset) {
  if (size == 0) {
    return;
  }
  handle->Write(context, buffer, size, offset);
}

void AsyncFileWriter::Write(data_ptr_t buffer, idx_t size) {
  while (size > 0) {
    auto written = handle->Write(context, buffer, size);
    if (written <= 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                      ERR_MSG("Failed to write to file \"", path, "\""));
    }
    auto written_size = NumericCast<idx_t>(written);
    if (written_size > size) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("File write exceeded the requested size for \"", path, "\""));
    }
    buffer += written_size;
    size -= written_size;
  }
}

void AsyncFileWriter::RethrowTaskError() {
  if (write_queue) {
    write_queue->RethrowTaskError();
  }
}

void AsyncFileWriter::RethrowError() const {
  if (first_error) {
    std::rethrow_exception(first_error);
  }
}

void AsyncFileWriter::ApplyBackpressure() {
  if (!write_queue->IsAsync()) {
    return;
  }
  RethrowTaskError();
  if (write_queue->HasOpenBatch()) {
    return;
  }
  SealCopiedBuffer(ScheduleMode::DEFER);
  write_queue->ApplyBackpressure();
}

void AsyncFileWriter::WaitAll() {
  WaitAllInternal(BatchDrainMode::PRESERVE_BATCH);
}

void AsyncFileWriter::WaitAllInternal(BatchDrainMode batch_drain_mode) {
  if (!write_queue->IsAsync()) {
    SealCopiedBuffer(ScheduleMode::DEFER);
    RethrowTaskError();
    return;
  }

  if (!write_queue->HasError()) {
    SealCopiedBuffer(ScheduleMode::DEFER);
  }
  write_queue->WaitAll(batch_drain_mode);
}

void AsyncFileWriter::Close() {
  if (finished) {
    RethrowError();
    return;
  }
  if (first_error) {
    auto error = first_error;
    try {
      AbortWrite();
    } catch (...) {  // NOLINT
    }
    std::rethrow_exception(error);
  }
  try {
    if (!write_queue->HasError()) {
      SealCopiedBuffer(ScheduleMode::DEFER);
    }
    write_queue->Close();
    if (handle->file_system.IsLocalFileSystem() &&
        handle->GetFileCompressionType().IsUncompressed()) {
      auto metadata = handle->Stats();
      if (metadata.file_type == FileType::FILE_TYPE_REGULAR &&
          metadata.file_size != NumericCast<int64_t>(total_written)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_IO_ERROR),
          ERR_MSG("File size mismatch for file \"", path, "\": expected ",
                  total_written, " bytes, found ", metadata.file_size,
                  " bytes"));
      }
    }
  } catch (...) {
    auto error = std::current_exception();
    if (!first_error) {
      first_error = error;
    }
    try {
      AbortWrite();
    } catch (...) {  // NOLINT
    }
    std::rethrow_exception(error);
  }
  try {
    handle->Close();
  } catch (...) {
    first_error = std::current_exception();
    publication_state = FileWritePublicationState::UNKNOWN;
    finished = true;
    auto failed_handle = std::move(handle);
    std::rethrow_exception(first_error);
  }
  publication_state = FileWritePublicationState::PUBLISHED;
  handle.reset();
  finished = true;
}

void AsyncFileWriter::AbortWrite() {
  if (finished) {
    RethrowError();
    return;
  }
  finished = true;
  copied_buffer.reset();

  auto error = first_error;
  try {
    write_queue->AbortWrites();
  } catch (...) {
    if (!error) {
      error = std::current_exception();
    }
  }
  auto abort_handle = std::move(handle);
  if (abort_handle) {
    try {
      abort_handle->AbortWrite();
    } catch (...) {
      if (!error) {
        error = std::current_exception();
      }
    }
  }
  if (error) {
    std::rethrow_exception(error);
  }
}

void AsyncFileWriter::Overwrite(const_data_ptr_t buffer, idx_t size,
                                idx_t offset) {
  WaitAll();
  const auto position =
    handle->CanSeek() ? handle->SeekPosition() : total_written;
  handle->Write(context, const_cast<data_ptr_t>(buffer), size, offset);
  if (handle->CanSeek() && handle->SeekPosition() != position) {
    handle->Seek(position);
  }
}

bool AsyncFileWriter::OverwritesInPlace() {
  return handle->OnDiskFile() &&
         handle->GetType() == FileType::FILE_TYPE_REGULAR &&
         handle->GetFileSize() == total_written;
}

}  // namespace duckdb
