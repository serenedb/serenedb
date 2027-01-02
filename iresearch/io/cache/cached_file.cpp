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

#include "iresearch/io/cache/cached_file.hpp"

#include "iresearch/io/files/compressed_file_system.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/meta/down_cast.hpp"

namespace duckdb {
namespace {

class CachedFiles final : public FileSystem {
 public:
  static CachedFiles& Get() {
    static CachedFiles files;
    return files;
  }

  std::string GetName() const override { return "CachedFiles"; }

  void Read(FileHandle& file, void* buffer, int64_t nr_bytes,
            idx_t location) override {
    auto& handle = HandleOf(file);
    if (!handle.CanSeek()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Positional read requires a seekable file: ", file.path));
    }
    if (!handle.CacheAllowed()) {
      const auto source = handle.GetFileHandle();
      source->Read(buffer, NumericCast<idx_t>(nr_bytes), location);
      return;
    }
    const auto size = NumericCast<idx_t>(nr_bytes);
    handle.Read(size, location).CopyTo(static_cast<data_ptr_t>(buffer), size);
  }

  int64_t Read(FileHandle& file, void* buffer, int64_t nr_bytes) override {
    auto& handle = HandleOf(file);
    if (!handle.CanSeek()) {
      return handle.ReadSequential(buffer, NumericCast<idx_t>(nr_bytes));
    }
    const auto position = handle.SeekPosition();
    const auto left = NumericCast<int64_t>(handle.GetFileSize() - position);
    nr_bytes = std::min(left, nr_bytes);
    if (nr_bytes <= 0 || !handle.CacheAllowed()) {
      Read(file, buffer, nr_bytes, position);
    } else {
      downCast<CachedFile>(file).Ahead().Read(
        static_cast<char*>(buffer), NumericCast<idx_t>(nr_bytes), position);
    }
    handle.Seek(position + NumericCast<idx_t>(nr_bytes));
    return nr_bytes;
  }

  void ReadInPlace(FileHandle& file, idx_t nr_bytes, idx_t location) override {
    const auto source = HandleOf(file).GetFileHandle();
    source->file_system.ReadInPlace(*source, nr_bytes, location);
  }

  int64_t GetFileSize(FileHandle& file) override {
    return NumericCast<int64_t>(HandleOf(file).GetFileSize());
  }
  timestamp_t GetLastModifiedTime(FileHandle& file) override {
    return HandleOf(file).GetLastModifiedTime();
  }
  std::string GetVersionTag(FileHandle& file) override {
    return HandleOf(file).GetVersionTag();
  }
  FileType GetFileType(FileHandle& file) override {
    return HandleOf(file).GetFileHandle()->GetType();
  }
  FileMetadata Stats(FileHandle& file) override {
    return HandleOf(file).GetFileHandle()->Stats();
  }
  bool OnDiskFile(FileHandle& file) override {
    return HandleOf(file).OnDiskFile();
  }

  void Seek(FileHandle& file, idx_t location) override {
    HandleOf(file).Seek(location);
  }
  void Reset(FileHandle& file) override { HandleOf(file).Seek(0); }
  idx_t SeekPosition(FileHandle& file) override {
    return HandleOf(file).SeekPosition();
  }

 private:
  static CachingFileHandle& HandleOf(FileHandle& file) {
    return downCast<CachedFile>(file).Handle();
  }
};

}  // namespace

CachedFile::CachedFile(FileSystem& source, const OpenFileInfo& path,
                       const FileOpenFlags& flags,
                       optional_ptr<FileOpener> opener)
  : FileHandle(CachedFiles::Get(), path.path, flags), _source(source) {
  CachingFileSystem files(source);
  _handle = files.OpenFile(path, flags, opener);
}

std::unique_ptr<FileHandle> CachedFile::Open(FileSystem& source,
                                             const OpenFileInfo& path,
                                             FileOpenFlags flags,
                                             optional_ptr<FileOpener> opener) {
  const auto mode = flags.GetCachingMode();
  if (mode == CachingMode::NO_CACHING ||
      (mode == CachingMode::CACHE_REMOTE_ONLY &&
       !FileSystem::IsRemoteFile(path.path))) {
    return source.OpenFile(path, flags, opener);
  }
  if (flags.OpenForWriting() || !flags.OpenForReading()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Files are only read through the cache"));
  }
  return std::make_unique<CachedFile>(source, path, flags, opener);
}

optional_ptr<CachingFileHandle> CachedFile::HandleOf(FileHandle& file) {
  return &file.file_system == &CachedFiles::Get()
           ? downCast<CachedFile>(file)._handle.get()
           : nullptr;
}

ReadAhead& CachedFile::Ahead() {
  if (!_ahead) {
    _ahead.emplace(_ahead_file.emplace(*this, _handle->GetFileSize(),
                                       Allocator::DefaultAllocator(),
                                       irs::Runtime::Get().Scheduler()));
  }
  return *_ahead;
}

void CachedFile::Close() {
  _ahead.reset();
  _ahead_file.reset();
  _handle.reset();
}

}  // namespace duckdb
