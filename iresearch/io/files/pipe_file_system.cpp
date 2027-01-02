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
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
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
      context(context_p) {
    if (codecs_p) {
      reader = std::make_unique<FileStreamReader>(*codecs_p, path,
                                                  std::move(candidate_p));
    }
  }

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
  std::unique_ptr<FileStreamReader> reader;
};

int64_t PipeFile::ReadChunk(void* buffer, int64_t nr_bytes) {
  if (reader) {
    return reader->Read(context, *child_handle, buffer, nr_bytes);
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
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("Cannot reset pipe file system"));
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

timestamp_t PipeFileSystem::GetLastModifiedTime(FileHandle& handle) {
  auto& child_handle = *downCast<PipeFile>(handle).child_handle;
  return child_handle.file_system.GetLastModifiedTime(child_handle);
}

bool PipeFileSystem::WritesMayBlock(FileHandle& handle) {
  return downCast<PipeFile>(handle).child_handle->WritesMayBlock();
}

std::unique_ptr<FileHandle> PipeFileSystem::OpenPipe(
  QueryContext context, std::unique_ptr<FileHandle> handle,
  optional_ptr<FileSystem> codecs, FileCompressionType candidate) {
  return std::make_unique<PipeFile>(context, std::move(handle), codecs,
                                    std::move(candidate));
}

}  // namespace duckdb
