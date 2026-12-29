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

#include "server/formats/copy/file_writer.hpp"

#include <cstring>
#include <mutex>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"

namespace duckdb {
namespace {

class OwnedBytes final : public AsyncWritePayload {
 public:
  OwnedBytes(const_data_ptr_t data_p, idx_t size_p)
    : data(std::make_unique_for_overwrite<data_t[]>(size_p)), size(size_p) {
    memcpy(data.get(), data_p, size);
  }

  data_ptr_t Ptr() override { return data.get(); }
  idx_t Size() const override { return size; }

 private:
  std::unique_ptr<data_t[]> data;
  idx_t size;
};

std::unique_ptr<AsyncFileWriter> OpenCopyFile(
  ClientContext& context, FileSystem& fs, const std::string& path,
  const FileCompressionType& compression, bool async_local_writes) {
  auto flags = FileFlags::FILE_FLAGS_WRITE |
               FileFlags::FILE_FLAGS_FILE_CREATE_NEW | compression;
  if (!FileSystem::IsRemoteFile(path) && !fs.FileExists(path) &&
      !fs.IsPipe(path)) {
    flags |= FileFlags::FILE_FLAGS_EXCLUSIVE_CREATE;
  }
  auto file = std::make_unique<AsyncFileWriter>(QueryContext(context), fs, path,
                                                flags, !async_local_writes);
  SDB_PARK_ONCE_ON_FAILURE("copy_file_opened");
  return file;
}

void GetWrittenStatistics(ClientContext&, FunctionData&,
                          GlobalFunctionData& gstate,
                          CopyFunctionFileStatistics& statistics) {
  downCast<CopyFileGlobalState>(gstate).SetWrittenStatistics(statistics);
}

idx_t FileSizeBytes(GlobalFunctionData& gstate) {
  return downCast<CopyFileGlobalState>(gstate).File().FileSize();
}

}  // namespace

void SetCopyFileCallbacks(CopyFunction& function) {
  function.copy_to_get_written_statistics = GetWrittenStatistics;
  function.file_size_bytes = FileSizeBytes;
}

CopyFileWriter::Batch::Batch(CopyFileWriter& writer_p)
  : writer(writer_p), guard(writer_p.lock) {
  writer.AwaitIdle();
  if (!writer.pieced) {
    file_batch =
      std::make_unique<AsyncFileWriter::BatchGuard>(writer.file->StartBatch());
  }
}

CopyFileWriter::Batch::~Batch() {
  if (file_batch) {
    file_batch->Abandon();
  }
}

void CopyFileWriter::Batch::Fail() {
  writer.error = std::current_exception();
  file_batch->Abandon();
  file_batch.reset();
  std::rethrow_exception(writer.error);
}

void CopyFileWriter::Batch::Overflow(const_data_ptr_t buffer,
                                     idx_t write_size) {
  if (writer.pieced) {
    writer.EnqueueBytes(buffer, write_size);
    return;
  }
  try {
    writer.file->WriteData(buffer, write_size);
  } catch (...) {
    Fail();
  }
  writer.written += write_size;
}

void CopyFileWriter::Batch::WriteData(
  std::unique_ptr<AsyncWritePayload> payload) {
  if (writer.pieced) {
    writer.EnqueueBytes(payload->Ptr(), payload->Size());
    return;
  }
  const auto size = payload->Size();
  try {
    writer.file->WriteData(std::move(payload));
  } catch (...) {
    Fail();
  }
  writer.written += size;
}

void CopyFileWriter::Batch::Finish() {
  if (writer.pieced) {
    writer.Drain(guard);
    return;
  }
  try {
    file_batch->Finish();
  } catch (...) {
    Fail();
  }
  file_batch.reset();
}

CopyFileWriter::CopyFileWriter(ClientContext& context, const std::string& path,
                               const FileCompressionType& compression,
                               std::string separator_p,
                               std::optional<int64_t> level,
                               bool async_local_writes)
  : CopyFileWriter(context, FileSystem::GetFileSystem(context), path,
                   compression, std::move(separator_p), level,
                   async_local_writes) {}

CopyFileWriter::CopyFileWriter(ClientContext& context, FileSystem& fs,
                               const std::string& path,
                               const FileCompressionType& compression,
                               std::string separator_p,
                               std::optional<int64_t> level,
                               bool async_local_writes)
  : pieced(CreatePiecedFile(fs, compression, path, level)),
    stream_compressed(!pieced &&
                      compression != FileCompressionType::UNCOMPRESSED),
    separator(std::move(separator_p)) {
  if (level && !pieced) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("COMPRESSION_LEVEL needs a gzip or zstd compressed file: ",
              path));
  }
  file = OpenCopyFile(context, fs, path,
                      pieced ? FileCompressionType::UNCOMPRESSED : compression,
                      async_local_writes);
  if (pieced) {
    compressor = pieced->CreateCompressor();
    const auto head = pieced->Head();
    file->WriteData(const_data_ptr_cast(head.data()), head.size());
    written = head.size();
  }
}

CopyFileWriter::~CopyFileWriter() = default;

void CopyFileWriter::WriteFrame(const_data_ptr_t data, idx_t size) {
  std::unique_lock<absl::Mutex> guard(lock);
  EnqueueBytes(data, size);
  Drain(guard);
}

std::unique_ptr<CompressedPiece> CopyFileWriter::Compress(
  std::span<const std::span<const data_t>> rows,
  std::unique_ptr<PieceCompressor>& rows_compressor) const {
  if (!rows_compressor) {
    rows_compressor = pieced->CreateCompressor();
  }
  auto piece = std::make_unique<CompressedPiece>();
  rows_compressor->Compress(rows, false, *piece);
  return piece;
}

void CopyFileWriter::WriteRows(std::unique_ptr<CompressedPiece> rows) {
  std::unique_lock<absl::Mutex> guard(lock);
  Separate();
  if (rows->input_size != 0) {
    EnqueuePiece(std::move(rows));
  }
  Drain(guard);
}

void CopyFileWriter::WriteRows(
  std::vector<std::unique_ptr<AsyncWritePayload>> rows) {
  std::unique_lock<absl::Mutex> guard(lock);
  Separate();
  for (auto& row : rows) {
    Enqueue(std::move(row));
  }
  Drain(guard);
}

idx_t CopyFileWriter::FileSize() {
  if (!stream_compressed) {
    return written.load(std::memory_order_relaxed);
  }
  std::unique_lock<absl::Mutex> guard(lock);
  const auto idle = [&] { return !writing; };
  lock.Await(absl::Condition(&idle));
  Drain(guard);
  return file->GetPhysicalFileSize();
}

bool CopyFileWriter::OverwritesInPlace() {
  absl::MutexLock guard(lock);
  return !pieced && !stream_compressed && file->OverwritesInPlace();
}

void CopyFileWriter::Overwrite(const_data_ptr_t data, idx_t size,
                               idx_t offset) {
  absl::MutexLock guard(lock);
  AwaitIdle();
  try {
    file->Overwrite(data, size, offset);
  } catch (...) {
    error = std::current_exception();
    throw;
  }
}

void CopyFileWriter::AwaitIdle() {
  const auto idle = [&] { return !writing; };
  lock.Await(absl::Condition(&idle));
  if (error) {
    std::rethrow_exception(error);
  }
}

idx_t CopyFileWriter::Close() {
  std::unique_lock<absl::Mutex> guard(lock);
  const auto idle = [&] { return !writing; };
  lock.Await(absl::Condition(&idle));
  if (pieced) {
    const auto tail = pieced->Tail();
    Enqueue(std::make_unique<OwnedBytes>(const_data_ptr_cast(tail.data()),
                                         tail.size()));
  }
  Drain(guard);
  file->Close();
  if (written_stats) {
    written_stats->file_size_bytes = written;
    written_stats->row_count = rows;
  }
  return written;
}

void CopyFileWriter::Separate() {
  if (!std::exchange(wrote_rows, true) || separator.empty()) {
    return;
  }
  if (!pieced) {
    Enqueue(std::make_unique<OwnedBytes>(const_data_ptr_cast(separator.data()),
                                         separator.size()));
    return;
  }
  if (!separator_piece) {
    separator_piece = std::make_unique<CompressedPiece>();
    compressor->Compress(const_data_ptr_cast(separator.data()),
                         separator.size(), *separator_piece);
  }
  pieced->Append(*separator_piece);
  Enqueue(std::make_unique<OwnedBytes>(separator_piece->data.get(),
                                       separator_piece->size));
}

void CopyFileWriter::Enqueue(std::unique_ptr<AsyncWritePayload> payload) {
  const auto size = payload->Size();
  if (size == 0) {
    return;
  }
  queued.push_back(std::move(payload));
  queued_bytes += size;
  written += size;
}

void CopyFileWriter::EnqueueBytes(const_data_ptr_t data, idx_t size) {
  if (size == 0) {
    return;
  }
  if (!pieced) {
    Enqueue(std::make_unique<OwnedBytes>(data, size));
    return;
  }
  auto piece = std::make_unique<CompressedPiece>();
  compressor->Compress(data, size, *piece);
  EnqueuePiece(std::move(piece));
}

void CopyFileWriter::EnqueuePiece(std::unique_ptr<CompressedPiece> piece) {
  pieced->Append(*piece);
  Enqueue(std::unique_ptr<AsyncWritePayload>(std::move(piece)));
}

void CopyFileWriter::Drain(std::unique_lock<absl::Mutex>& guard) {
  if (error) {
    std::rethrow_exception(error);
  }
  if (writing) {
    const auto has_room = [&] {
      return queued_bytes < MAX_QUEUED_BYTES || error;
    };
    lock.Await(absl::Condition(&has_room));
    if (error) {
      std::rethrow_exception(error);
    }
    return;
  }
  Write(guard, nullptr, 0);
}

void CopyFileWriter::Write(std::unique_lock<absl::Mutex>& guard,
                           const_data_ptr_t data, idx_t size) {
  writing = true;
  while (!queued.empty() || size != 0) {
    auto batch = std::move(queued);
    queued.clear();
    queued_bytes = 0;
    guard.unlock();
    try {
      for (auto& payload : batch) {
        file->WriteData(std::move(payload));
      }
      if (size != 0) {
        file->WriteData(data, size);
        size = 0;
      }
      file->ApplyBackpressure();
    } catch (...) {
      guard.lock();
      writing = false;
      error = std::current_exception();
      throw;
    }
    guard.lock();
  }
  writing = false;
}

}  // namespace duckdb
