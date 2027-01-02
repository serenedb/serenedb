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

#include <absl/synchronization/mutex.h>

#include <memory>

#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/io/cache/file_buffer_handle_group.hpp"
#include "iresearch/io/cache/validation.hpp"
#include "iresearch/io/cache/validation_mode.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/open_file_info.hpp"
#include "iresearch/io/files/open_flags.hpp"
#include "iresearch/io/files/opener.hpp"
#include "iresearch/runtime/query_context.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/sync/blocking_once.hpp"

namespace duckdb {

class ClientContext;
class CachingFileSystem;

struct ReadThroughputEstimator {
  //! Record a timed read.
  void AddSample(double seconds, idx_t bytes);
  //! Try to produce an estimate. Needs reads of at least two different sizes to
  //! separate latency from bandwidth.
  bool TryEstimate(NetworkThroughputEstimate& result) const;

 private:
  mutable absl::Mutex lock;
  idx_t sample_count = 0;
  double sum_bytes = 0;
  double sum_seconds = 0;
  //! sum of bytes squared
  double sum_bytes_sq = 0;
  //! sum of bytes times seconds
  double sum_bytes_seconds = 0;
};

struct CachingFileHandle {
 public:
  CachingFileHandle(QueryContext context,
                    CachingFileSystem& caching_file_system,
                    const OpenFileInfo& path, FileOpenFlags flags,
                    optional_ptr<FileOpener> opener);

 public:
  //! Get shared ownership of the underlying FileHandle
  std::shared_ptr<FileHandle> GetFileHandle();
  //! Read [nr_bytes] bytes at the requested [location].
  //! Returns a buffer handle group that keeps the data pinned in memory.
  FileBufferHandleGroup Read(idx_t nr_bytes, idx_t location);
  int64_t ReadSequential(void* buffer, idx_t nr_bytes);
  std::optional<FileBufferHandleGroup> TryReadResident(idx_t nr_bytes,
                                                       idx_t location);
  optional_idx ReadAhead(idx_t nr_bytes, idx_t location, idx_t needed);
  bool CacheAllowed() const;
  bool IsAnonymousInput() const { return anonymous_input; }
  //! Get some properties of the file
  std::string GetPath() const { return path.path; }
  idx_t GetFileSize() { return info.validation.file_size.GetIndex(); }
  timestamp_t GetLastModifiedTime() { return info.validation.last_modified; }
  std::string GetVersionTag() { return info.validation.version_tag; }
  const CacheValidationInfo& GetValidationInfo() const {
    return info.validation;
  }
  bool Validate() const;
  bool CanSeek() { return info.can_seek; }
  bool IsRemoteFile() const { return FileSystem::IsRemoteFile(path.path); }
  bool OnDiskFile() { return info.on_disk; }
  bool TryGetNetworkThroughput(NetworkThroughputEstimate& result);
  idx_t SeekPosition() { return position; }
  void Seek(idx_t location);

 private:
  //! Remove the 'force_full_download' option from the file handle if present,
  //! and return whether it was present
  bool StripForceFullDownloadIfPresent();
  //! The external file cache's view of the file, registered on first use; null
  //! when reads must not use the cache
  std::shared_ptr<InputFile> GetInputFile();
  FileBufferHandleGroup ReadUncached(idx_t nr_bytes, idx_t location);
  FileBufferHandleGroup ReadMapped(idx_t nr_bytes, idx_t location);
  FileBufferHandleGroup PinMapped(idx_t nr_bytes, idx_t location);
  void Map();
  //! Record a timed read of a local file into the throughput estimate
  void RecordReadThroughput(double total_seconds, idx_t bytes);

 private:
  QueryContext context;
  //! The client file system (copied, as the caching file system can be
  //! destroyed before the handle)
  FileSystem& file_system;
  //! For opening the file (possibly with extra info)
  OpenFileInfo path;
  //! Flags used to open the file
  FileOpenFlags flags;
  bool anonymous_input = false;
  //! File opener, which contains file open context.
  optional_ptr<FileOpener> opener;
  //! Cache validation mode for this file
  CacheValidationMode validate;

  //! The metadata of the file: from the cache when it knew the file at the
  //! open, otherwise from opening it
  ExternalFileCacheFileInfo info;
  absl::Mutex file_handle_mutex;
  //! File handle for the internal filesystem.
  std::shared_ptr<FileHandle> file_handle ABSL_GUARDED_BY(file_handle_mutex);
  //! The freshness deadline of the metadata, which the responses to this
  //! handle's reads tighten
  std::optional<timestamp_t> cache_valid_until
    ABSL_GUARDED_BY(file_handle_mutex);
  std::shared_ptr<InputFile> cached_file ABSL_GUARDED_BY(file_handle_mutex);

  //! Current position (if non-seeking reads)
  idx_t position{0};
  irs::BlockingOnce mapped;
  std::shared_ptr<MemoryMappedFile> mapping;

  //! Throughput fitted from this handle's own uncached reads, used for local
  //! files (remote files measure their own).
  ReadThroughputEstimator throughput_estimator;
};

class CachingFileSystem {
 private:
  friend struct CachingFileHandle;

 public:
  // Notice, the provided [file_system] should be a raw, non-caching filesystem.
  explicit CachingFileSystem(FileSystem& file_system_p)
    : file_system(file_system_p) {}

 public:
  static CachingFileSystem Get(ClientContext& context) {
    return CachingFileSystem(FileSystem::GetFileSystem(context));
  }

  std::unique_ptr<CachingFileHandle> OpenFile(
    const OpenFileInfo& path, const FileOpenFlags& flags,
    optional_ptr<FileOpener> opener = nullptr);
  std::unique_ptr<CachingFileHandle> OpenFile(
    QueryContext context, const OpenFileInfo& path, const FileOpenFlags& flags,
    optional_ptr<FileOpener> opener = nullptr);
  //! Whether reads of [path] go through the external file cache: remote files,
  //! and local ones when cache_local_files is set
  static bool ShouldCacheFile(const std::string& path);

 private:
  //! The Client FileSystem (needs to be client-specific so we can do, e.g.,
  //! HTTPFS profiling)
  FileSystem& file_system;
};

}  // namespace duckdb
