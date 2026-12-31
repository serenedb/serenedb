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

#include <algorithm>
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
    file(fs.OpenFile(path, flags | FileLockType::WRITE_LOCK)) {
  absl::Cleanup abort = [&] { Abort(); };
  const bool local = file->OnDiskFile();
  if (!(local && local_in_place) && file->WritesMayBlock() &&
      TaskScheduler::QueryAsyncThreads(context) != 0) {
    queue = std::make_unique<AsyncWriteQueue>(context, *file, local);
  }
  std::move(abort).Cancel();
}

AsyncFileWriter::~AsyncFileWriter() { Abort(); }

std::unique_ptr<AsyncWritePayload> AsyncFileWriter::Copy(const_data_ptr_t data,
                                                         idx_t size) const {
  auto copied = std::make_unique<CopiedBytes>(context, size);
  copied->Append(data, size);
  return copied;
}

void AsyncFileWriter::WriteData(const_data_ptr_t data, idx_t size) {
  if (queue && size >= STAGING_BYTES) {
    WriteData(Copy(data, size));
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
    return;
  }
  if (queue) {
    queue->Push(std::move(staged));
    return;
  }
  file->Write(context, staged->Ptr(), staged->Size());
  staged->Clear();
}

void AsyncFileWriter::WaitAll() {
  WriteStaged();
  if (queue) {
    queue->WaitAll();
  }
}

void AsyncFileWriter::ApplyBackpressure() {
  if (queue) {
    WriteStaged();
    queue->ApplyBackpressure();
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
