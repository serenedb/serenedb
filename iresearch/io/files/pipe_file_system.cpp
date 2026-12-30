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

#include "iresearch/io/files/pipe_file_system.hpp"

#include "iresearch/io/files/compressed_file_system.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/local_file_system.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/meta/down_cast.hpp"

namespace duckdb {
namespace {

struct PipeFileSystemHolder {
  PipeFileSystem pipe_fs;
};

class PipeFile : private PipeFileSystemHolder, public FileHandle {
 public:
  explicit PipeFile(QueryContext context_p,
                    std::unique_ptr<FileHandle> child_handle_p,
                    optional_ptr<FileSystem> codecs_p,
                    FileCompressionType candidate_p)
    : FileHandle(pipe_fs, child_handle_p->path, child_handle_p->GetFlags()),
      child_handle(std::move(child_handle_p)),
      context(context_p),
      codecs(codecs_p),
      candidate(std::move(candidate_p)) {}

  std::unique_ptr<FileHandle> child_handle;

 public:
  int64_t ReadChunk(void* buffer, int64_t nr_bytes);
  int64_t WriteChunk(void* buffer, int64_t nr_bytes);

  bool IsAnonymousInput() const override {
    return child_handle->IsAnonymousInput();
  }

  void Close() override {}

 private:
  QueryContext context;
  optional_ptr<FileSystem> codecs;
  FileCompressionType candidate;
  char small[FileStreamDecoder::SIGNATURE_SIZE];
  std::string_view remaining;
};

int64_t PipeFile::ReadChunk(void* buffer, int64_t nr_bytes) {
  if (!nr_bytes) {
    return 0;
  }
  if (codecs) {
    auto* prefix = NumericCast<idx_t>(nr_bytes) >= sizeof(small)
                     ? static_cast<char*>(buffer)
                     : small;
    idx_t size = 0;
    FileCompressionType detected;
    do {
      const auto n =
        child_handle->Read(context, prefix + size, sizeof(small) - size);
      size += NumericCast<idx_t>(n);
      detected = FileStreamDecoder::Detect({prefix, size}, !n, candidate);
    } while (detected.IsAutoDetect());
    auto registry = std::exchange(codecs, nullptr);
    if (detected.IsCompressed()) {
      auto fs = registry->GetCompressedFileSystem(detected, path);
      child_handle =
        fs->OpenCompressedFile(context, std::move(child_handle), false);
      downCast<CompressedFile>(*child_handle).Prime({prefix, size});
    } else if (prefix == buffer || !size) {
      return NumericCast<int64_t>(size);
    } else {
      remaining = {small, size};
    }
  }
  if (!remaining.empty()) {
    auto count =
      std::min<idx_t>(remaining.size(), NumericCast<idx_t>(nr_bytes));
    memcpy(buffer, remaining.data(), count);
    remaining.remove_prefix(count);
    return NumericCast<int64_t>(count);
  }
  return child_handle->Read(context, buffer,
                            UnsafeNumericCast<idx_t>(nr_bytes));
}
int64_t PipeFile::WriteChunk(void* buffer, int64_t nr_bytes) {
  return child_handle->Write(context, buffer,
                             UnsafeNumericCast<idx_t>(nr_bytes));
}

}  // namespace

void PipeFileSystem::Reset(FileHandle& handle) {
  throw InternalException("Cannot reset pipe file system");
}

int64_t PipeFileSystem::Read(FileHandle& handle, void* buffer,
                             int64_t nr_bytes) {
  auto& pipe = downCast<PipeFile>(handle);
  return pipe.ReadChunk(buffer, nr_bytes);
}

int64_t PipeFileSystem::Write(FileHandle& handle, void* buffer,
                              int64_t nr_bytes) {
  auto& pipe = downCast<PipeFile>(handle);
  return pipe.WriteChunk(buffer, nr_bytes);
}

int64_t PipeFileSystem::GetFileSize(FileHandle& handle) { return 0; }

timestamp_t PipeFileSystem::GetLastModifiedTime(FileHandle& handle) {
  auto& child_handle = *downCast<PipeFile>(handle).child_handle;
  return child_handle.file_system.GetLastModifiedTime(child_handle);
}

bool PipeFileSystem::WritesMayBlock(FileHandle& handle) {
  return downCast<PipeFile>(handle).child_handle->WritesMayBlock();
}

void PipeFileSystem::FileSync(FileHandle& handle) {}

std::unique_ptr<FileHandle> PipeFileSystem::OpenPipe(
  QueryContext context, std::unique_ptr<FileHandle> handle,
  optional_ptr<FileSystem> codecs, FileCompressionType candidate) {
  return std::make_unique<PipeFile>(context, std::move(handle), codecs,
                                    std::move(candidate));
}

}  // namespace duckdb
