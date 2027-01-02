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

#include <absl/synchronization/mutex.h>

#include <atomic>
#include <memory>
#include <string>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/opener.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "server/remote/files/store.hpp"

namespace irs::httpfs {

class Upload;
class RemoteFileSystem;

struct Download {
  struct Data {
    duckdb::AllocatedData bytes;
    ObjectMeta meta;
  };

  std::shared_ptr<const Data> Find() const;
  void Invalidate();

  mutable absl::Mutex mutex;
  std::shared_ptr<const Data> data ABSL_GUARDED_BY(mutex);
  bool running ABSL_GUARDED_BY(mutex) = false;
};

enum class Ranges : uint8_t {
  Unknown,
  Supported,
  Unsupported,
};

class FileState {
 public:
  Download download;

  Ranges Probe();
  void Resolve(Ranges result);
  void Abandon();

 private:
  absl::Mutex _mutex;
  bool _probing ABSL_GUARDED_BY(_mutex) = false;
  std::atomic<Ranges> _support = Ranges::Unknown;
};

class MetadataCache final {
 public:
  explicit MetadataCache(bool global) noexcept : _global{global} {}

  bool Global() const noexcept { return _global; }
  bool Find(const std::string& path, ObjectMeta& meta);
  void Insert(const std::string& path, const ObjectMeta& meta);
  void Erase(std::string_view path);
  void Clear();

 private:
  const bool _global;
  absl::Mutex _mutex;
  containers::FlatHashMap<std::string, ObjectMeta> _entries
    ABSL_GUARDED_BY(_mutex);
};

class QueryState final {
 public:
  static std::shared_ptr<QueryState> Get(
    duckdb::optional_ptr<duckdb::FileOpener> opener);

  std::shared_ptr<FileState> File(const std::string& path);
  void Forget(const std::string& path);
  void QueryEnd();
  void WriteProfilingInformation(std::string* out) const;

  http::Stats stats;
  http::Stats azure;
  std::atomic<bool> stats_used = false;
  std::atomic<bool> azure_used = false;
  std::atomic<bool> aborts_unanswered = false;
  MetadataCache metadata{false};

 private:
  absl::Mutex _mutex;
  containers::FlatHashMap<std::string, std::shared_ptr<FileState>> _files
    ABSL_GUARDED_BY(_mutex);
};

struct ReadPolicy {
  Condition condition = Condition::None;
  bool validate_etag = true;
  bool fallback = false;
  std::string condition_value;
  Version version;
  std::string etag;
};

enum class Trust : uint8_t {
  Confirmed,
  Recorded,
  Dropped,
};

class RemoteHandle : public duckdb::FileHandle {
 public:
  RemoteHandle(RemoteFileSystem& fs, const duckdb::OpenFileInfo& file,
               duckdb::FileOpenFlags flags, std::shared_ptr<Store> store,
               std::string key);
  ~RemoteHandle() override;

  void Close() override;
  void LogClose();

  RemoteFileSystem& Fs() const noexcept;

  std::shared_ptr<Store> store;
  std::shared_ptr<duckdb::ExtendedOpenFileInfo> extended;
  const duckdb::ExtendedOpenFileInfo* indexed = nullptr;
  std::string key;
  ObjectMeta meta;
  ReadPolicy read;
  std::atomic<Trust> trust = Trust::Confirmed;
  bool initialized = false;
  bool full_download = false;
  bool fallback = true;
  bool overwrite = false;
  bool metadata_only = false;
  bool not_found = false;
  bool pin_versions = false;
  bool validate_etag = true;
  bool fallback_setting = true;
  bool force_download = false;
  bool ignore_freshness = false;
  Version requested;
  std::shared_ptr<QueryState> query;
  std::shared_ptr<FileState> state;
  duckdb::Allocator* allocator = nullptr;
  uint64_t download_threshold = 0;
  std::unique_ptr<Upload> upload;

  void Fresh(std::optional<duckdb::timestamp_t> until);
  std::optional<duckdb::timestamp_t> ValidUntil() const;
  bool Reusable() const;

  void Sample(double seconds, uint64_t bytes, double first_byte);
  bool Estimate(duckdb::NetworkThroughputEstimate& result) const;

  absl::Mutex cursor_mutex;
  uint64_t cursor ABSL_GUARDED_BY(cursor_mutex) = 0;

  uint64_t read_buffer_size = 0;
  absl::Mutex buffer_mutex;
  std::unique_ptr<char[]> read_buffer ABSL_GUARDED_BY(buffer_mutex);
  uint64_t buffer_start ABSL_GUARDED_BY(buffer_mutex) = 0;
  uint64_t buffer_end ABSL_GUARDED_BY(buffer_mutex) = 0;

 private:
  mutable absl::Mutex _mutex;
  std::optional<duckdb::timestamp_t> _valid_until ABSL_GUARDED_BY(_mutex);
  double _latency ABSL_GUARDED_BY(_mutex) = 0;
  double _bandwidth ABSL_GUARDED_BY(_mutex) = 0;
  uint64_t _samples ABSL_GUARDED_BY(_mutex) = 0;
};

class RemoteFileSystem : public duckdb::FileSystem {
 public:
  void Read(duckdb::FileHandle& handle, void* buffer, int64_t nr_bytes,
            duckdb::idx_t location) override;
  int64_t Read(duckdb::FileHandle& handle, void* buffer,
               int64_t nr_bytes) override;
  void ReadScattered(duckdb::FileHandle& handle,
                     std::span<const duckdb::FileReadTarget> targets,
                     duckdb::idx_t location) override;
  void ReadStreamed(duckdb::FileHandle& handle,
                    std::span<const duckdb::FileReadTarget> targets,
                    duckdb::idx_t location,
                    duckdb::FileReadProgress& progress) override;
  void Write(duckdb::FileHandle& handle, void* buffer, int64_t nr_bytes,
             duckdb::idx_t location) override;
  int64_t Write(duckdb::FileHandle& handle, void* buffer,
                int64_t nr_bytes) override;
  void WriteHeld(duckdb::FileHandle& handle, duckdb::data_ptr_t buffer,
                 duckdb::idx_t nr_bytes, duckdb::idx_t location,
                 uint32_t crc32c,
                 std::unique_ptr<duckdb::FileWriteHold> hold) override;
  void FileSync(duckdb::FileHandle& handle) override;
  void AbortFileWrite(duckdb::FileHandle& handle) override;
  duckdb::FileWriteMode GetWriteMode(duckdb::FileHandle& handle) override;
  int64_t GetFileSize(duckdb::FileHandle& handle) override;
  duckdb::timestamp_t GetLastModifiedTime(duckdb::FileHandle& handle) override;
  std::string GetVersionTag(duckdb::FileHandle& handle) override;
  std::optional<duckdb::timestamp_t> GetCacheValidUntil(
    duckdb::FileHandle& handle) override;
  duckdb::FileType GetFileType(duckdb::FileHandle& handle) override;
  duckdb::FileMetadata Stats(duckdb::FileHandle& handle) override;
  void Seek(duckdb::FileHandle& handle, duckdb::idx_t location) override;
  duckdb::idx_t SeekPosition(duckdb::FileHandle& handle) override;
  bool CanSeek(duckdb::FileHandle&) override { return true; }
  bool OnDiskFile(duckdb::FileHandle&) override { return false; }
  bool IsPipe(const std::string&,
              duckdb::optional_ptr<duckdb::FileOpener>) override {
    return false;
  }
  std::string PathSeparator(const std::string&) override { return "/"; }
  bool TryGetNetworkThroughput(
    duckdb::FileHandle& handle,
    duckdb::NetworkThroughputEstimate& result) override;
  duckdb::FileExistence TryFileExists(
    const std::string& path, duckdb::optional_ptr<duckdb::FileOpener> opener,
    duckdb::optional_ptr<irs::pg::SqlErrorData> error) override;

  void Forget(std::string_view path);
  std::unique_ptr<RemoteHandle> OpenRemote(
    const duckdb::OpenFileInfo& file, duckdb::FileOpenFlags flags,
    duckdb::optional_ptr<duckdb::FileOpener> opener);

 protected:
  std::unique_ptr<duckdb::FileHandle> OpenFileExtended(
    const duckdb::OpenFileInfo& file, duckdb::FileOpenFlags flags,
    duckdb::optional_ptr<duckdb::FileOpener> opener) override;
  bool SupportsOpenFileExtended() const override { return true; }

  virtual std::unique_ptr<RemoteHandle> CreateHandle(
    const duckdb::OpenFileInfo& file, duckdb::FileOpenFlags flags,
    duckdb::optional_ptr<duckdb::FileOpener> opener) = 0;
  virtual bool ProbeWithRange(const Failure& failure) const {
    return failure.status != 404 && failure.status != 301;
  }
  virtual http::Stats* StatsOf(QueryState& query,
                               duckdb::optional_ptr<duckdb::FileOpener> opener);

  std::unique_ptr<RemoteHandle> OpenMetadata(
    std::string path, duckdb::optional_ptr<duckdb::FileOpener> opener);
  std::shared_ptr<MetadataCache> GlobalCache();

 private:
  void Initialize(RemoteHandle& handle,
                  duckdb::optional_ptr<duckdb::FileOpener> opener);
  void Configure(RemoteHandle& handle,
                 duckdb::optional_ptr<duckdb::FileOpener> opener);
  void LoadMeta(RemoteHandle& handle);
  void Probe(RemoteHandle& handle);
  void Finalize(RemoteHandle& handle);
  void Adopt(RemoteHandle& handle, const ObjectMeta& meta);
  std::shared_ptr<const Download::Data> FullDownload(RemoteHandle& handle);
  void ReadAt(RemoteHandle& handle,
              std::span<const duckdb::FileReadTarget> targets,
              uint64_t location, duckdb::FileReadProgress* progress);
  void ReadBuffered(RemoteHandle& handle, char* out, uint64_t size,
                    uint64_t location);
  bool TryRange(RemoteHandle& handle,
                std::span<const duckdb::FileReadTarget> targets,
                uint64_t location, duckdb::FileReadProgress* progress);
  void ForgetChanged(const RemoteHandle& handle);
  void Check(RemoteHandle& handle, const http::Head& head);
  void CheckCached(RemoteHandle& handle, const Download::Data& data);
  [[noreturn]] void ConditionFailed(RemoteHandle& handle);
  void WriteAt(RemoteHandle& handle, duckdb::const_data_ptr_t data,
               uint64_t size, uint64_t location, uint32_t crc32c,
               std::unique_ptr<duckdb::FileWriteHold> hold);

  absl::Mutex _cache_mutex;
  std::shared_ptr<MetadataCache> _global ABSL_GUARDED_BY(_cache_mutex);
};

}  // namespace irs::httpfs
