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

#include "server/formats/copy/async_file_writer.hpp"

#include <absl/cleanup/cleanup.h>

<<<<<<< HEAD
#include <algorithm>
=======
>>>>>>> origin/main
#include <cstring>
#include <utility>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {
namespace {

constexpr idx_t STAGING_BYTES = idx_t(4) << 10;

}  // namespace

class AsyncFileWriter::CopiedBytes final : public AsyncWritePayload {
 public:
  CopiedBytes(ClientContext& context, idx_t capacity)
    : data(BufferAllocator::Get(context).Allocate(capacity)) {}

  data_ptr_t Ptr() final { return data.get(); }
  idx_t Size() const final { return size; }
  idx_t Room() const { return data.GetSize() - size; }
  void Append(const_data_ptr_t bytes, idx_t count) {
    std::memcpy(data.get() + size, bytes, count);
    size += count;
  }
  void Clear() { size = 0; }

 private:
  AllocatedData data;
  idx_t size = 0;
};

AsyncFileWriter::AsyncFileWriter(ClientContext& context_p, FileSystem& fs,
                                 const std::string& path,
                                 const FileOpenFlags& flags,
                                 bool local_in_place)
  : context(context_p),
<<<<<<< HEAD
    file(fs.OpenFile(path, flags | FileLockType::WRITE_LOCK)) {
  absl::Cleanup abort = [&] { Abort(); };
  const bool local = file->OnDiskFile();
  if (!(local && local_in_place) && file->WritesMayBlock() &&
      TaskScheduler::QueryAsyncThreads(context) != 0) {
    queue = std::make_unique<AsyncWriteQueue>(context, *file, local);
  }
=======
    client_context(RequireClientContext(context_p)),
    fs(fs_p),
    path(path_p),
    local_in_place(local_in_place_p) {
  handle = fs.OpenFile(path, open_flags | FileLockType::WRITE_LOCK);
  absl::Cleanup abort = [&] { handle->AbortWriteQuietly(); };
  ManagedAsyncWriteStreamTarget& target = *this;
  write_queue =
    std::make_unique<ManagedAsyncWriteStreamQueue>(client_context, target);
>>>>>>> origin/main
  std::move(abort).Cancel();
}

AsyncFileWriter::~AsyncFileWriter() { Abort(); }

void AsyncFileWriter::WriteData(const_data_ptr_t data, idx_t size) {
  if (queue && size >= STAGING_BYTES) {
    auto copied = std::make_unique<CopiedBytes>(context, size);
    copied->Append(data, size);
    WriteData(std::move(copied));
    return;
  }
  total_written += size;
  const auto staged_bytes = staged ? staged->Size() : 0;
  if (queue || size < 2 * STAGING_BYTES - staged_bytes) {
    Stage(data, size);
    return;
  }
  if (staged_bytes != 0) {
    const auto head = staged->Room();
    staged->Append(data, head);
    WriteStaged();
    data += head;
    size -= head;
  }
  file->Write(context, const_cast<data_ptr_t>(data), size);
}

void AsyncFileWriter::WriteData(std::unique_ptr<AsyncWritePayload> payload) {
  const auto size = payload->Size();
  if (!queue) {
    WriteData(payload->Ptr(), size);
    return;
  }
<<<<<<< HEAD
  total_written += size;
  WriteStaged();
  queue->Push(std::move(payload));
}

void AsyncFileWriter::Stage(const_data_ptr_t data, idx_t size) {
  while (size != 0) {
    if (!staged) {
      staged = std::make_unique<CopiedBytes>(context, STAGING_BYTES);
    }
    const auto count = std::min(size, staged->Room());
    staged->Append(data, count);
    data += count;
    size -= count;
    if (staged->Room() == 0) {
      WriteStaged();
    }
  }
}

void AsyncFileWriter::WriteStaged() {
  if (!staged || staged->Size() == 0) {
=======
  VerifyOpen();
  if (!write_queue->IsAsync()) {
    WriteDataSynchronously(const_cast<data_ptr_t>(buffer), write_size);
>>>>>>> origin/main
    return;
  }
  if (queue) {
    queue->Push(std::move(staged));
    return;
  }
<<<<<<< HEAD
  file->Write(context, staged->Ptr(), staged->Size());
  staged->Clear();
}

void AsyncFileWriter::WaitAll() {
  WriteStaged();
  if (queue) {
    queue->WaitAll();
=======
  Stage(buffer, write_size);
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
  VerifyOpen();
  if (!write_queue->IsAsync()) {
    // Keep the no-async path buffered like BufferedFileWriter instead of
    // turning every owned buffer into a syscall.
    WriteDataSynchronously(buffer->Ptr(), buffer->Size());
    return;
  }
  SealCopiedBuffer(ScheduleMode::DEFER);
  RegisterWrite(std::move(buffer));
}

void AsyncFileWriter::RegisterWrite(std::unique_ptr<AsyncWriteBuffer> buffer) {
  const auto offset = total_written;
  total_written += buffer->Size();
  write_queue->RegisterWrite(std::move(buffer), offset);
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
  Stage(buffer, write_size);
}

void AsyncFileWriter::Stage(const_data_ptr_t buffer, idx_t write_size) {
  while (write_size > 0) {
    if (!copied_buffer) {
      copied_buffer_offset = total_written;
      copied_buffer = std::make_unique<CopiedAsyncWriteBuffer>(
        client_context, AsyncWriteConfig::COPIED_BUFFER_CAPACITY);
    }
    const auto append_size = std::min(write_size, copied_buffer->Remaining());
    copied_buffer->Append(buffer, append_size);
    total_written += append_size;
    buffer += append_size;
    write_size -= append_size;
    if (copied_buffer->Remaining() == 0) {
      SealCopiedBuffer();
    }
  }
}

void AsyncFileWriter::SealCopiedBuffer(ScheduleMode schedule_mode) {
  if (!copied_buffer || copied_buffer->Size() == 0) {
    return;
  }
  write_queue->RegisterWrite(std::move(copied_buffer), copied_buffer_offset,
                             schedule_mode);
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
>>>>>>> origin/main
  }
}

void AsyncFileWriter::VerifyOpen() {
  RethrowTaskError();
  if (finished) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Cannot write to closed file \"", path, "\""));
  }
}

void AsyncFileWriter::ApplyBackpressure() {
<<<<<<< HEAD
  if (queue) {
    WriteStaged();
    queue->ApplyBackpressure();
=======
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
  if (!write_queue->HasError()) {
    SealCopiedBuffer(ScheduleMode::DEFER);
  }
  write_queue->WaitAll();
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
    finished = true;
    auto failed_handle = std::move(handle);
    std::rethrow_exception(first_error);
  }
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
>>>>>>> origin/main
  }
}

void AsyncFileWriter::Overwrite(const_data_ptr_t data, idx_t size,
                                idx_t offset) {
  WaitAll();
  const auto position = file->CanSeek() ? file->SeekPosition() : total_written;
  file->Write(context, const_cast<data_ptr_t>(data), size, offset);
  if (file->CanSeek() && file->SeekPosition() != position) {
    file->Seek(position);
  }
}

bool AsyncFileWriter::OverwritesInPlace() {
  return file->OnDiskFile() && file->GetType() == FileType::FILE_TYPE_REGULAR &&
         file->GetFileSize() == total_written;
}

idx_t AsyncFileWriter::GetPhysicalFileSize() {
  WaitAll();
  return file->GetFileSize();
}

void AsyncFileWriter::Close() {
  absl::Cleanup abort = [&] { Abort(); };
  WaitAll();
  if (file->file_system.IsLocalFileSystem() &&
      file->GetFileCompressionType().IsUncompressed()) {
    const auto metadata = file->Stats();
    if (metadata.file_type == FileType::FILE_TYPE_REGULAR &&
        metadata.file_size != NumericCast<int64_t>(total_written)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_IO_ERROR),
        ERR_MSG("File size mismatch for file \"", file->path, "\": expected ",
                total_written, " bytes, found ", metadata.file_size, " bytes"));
    }
  }
  std::move(abort).Cancel();
  queue.reset();
  const auto closing = std::move(file);
  closing->Close();
}

void AsyncFileWriter::Abort() noexcept {
  queue.reset();
  if (!file) {
    return;
  }
  try {
    file->AbortWrite();
  } catch (std::exception&) {  // NOLINT
  }
  file.reset();
}

}  // namespace duckdb
