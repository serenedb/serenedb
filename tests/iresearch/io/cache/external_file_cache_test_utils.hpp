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

#include <absl/base/thread_annotations.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/synchronization/mutex.h>
#include <absl/time/clock.h>
#include <absl/time/time.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <future>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/io/files/local_file_system.hpp"
#include "iresearch/io/files/open_file_info.hpp"
#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace duckdb::cache_test {

class FileCacheTest : public TestBase {
 protected:
  static void SetUpTestSuite() {
    tests::DropCachedBlocks(irs::Runtime::Get().FileCache());
    ClearReleasedCopies();
  }

  void TearDown() override {
    ClearReleasedCopies();
    TestBase::TearDown();
  }

 private:
  static void ClearReleasedCopies() {
    auto& buffers = irs::Runtime::Get().Buffers();
    if (buffers.GetUsedSwap() != 0) {
      const auto limit = buffers.GetMaxSwap();
      buffers.SetSwapLimit(0);
      buffers.SetSwapLimit(limit);
    }
  }
};

constexpr idx_t BLOCK = ExternalFileCache::DEFAULT_BLOCK_SIZE;
constexpr idx_t PIECE_SIZE = 4ULL * 1024ULL * 1024ULL;

constexpr idx_t BlockCountOf(idx_t size) { return (size + BLOCK - 1) / BLOCK; }

constexpr idx_t PIECE_BLOCKS = BlockCountOf(PIECE_SIZE);
constexpr idx_t REQUEST_BLOCKS = BlockCountOf(ExternalFileCache::MAX_REQUEST);

inline uint8_t ExpectedByte(idx_t offset) {
  return static_cast<uint8_t>((offset * 31 + offset / BLOCK * 7) & 0xFF);
}

class CountingSourceFileSystem : public LocalFileSystem {
 public:
  void Read(FileHandle& handle, void* buffer, int64_t nr_bytes,
            idx_t location) override {
    absl::Duration delay;
    {
      absl::MutexLock guard(lock);
      reads.emplace_back(location, NumericCast<idx_t>(nr_bytes));
      auto released = [&]() ABSL_NO_THREAD_SAFETY_ANALYSIS {
        return !hold || released_reads.contains(location);
      };
      lock.Await(absl::Condition(&released));
      if (failures > 0) {
        failures--;
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                        ERR_MSG("injected read failure"));
      }
      delay = latency +
              absl::Seconds(bandwidth > 0 ? double(nr_bytes) / bandwidth : 0);
    }
    absl::SleepFor(delay);
    LocalFileSystem::Read(handle, buffer, nr_bytes, location);
  }
  void ReadScattered(FileHandle& handle,
                     std::span<const FileReadTarget> targets,
                     idx_t location) override {
    FileSystem::ReadScattered(handle, targets, location);
  }
  void ReadStreamed(FileHandle& handle, std::span<const FileReadTarget> targets,
                    idx_t location, FileReadProgress& progress) override {
    bool streamed;
    {
      absl::MutexLock guard(lock);
      streamed = streams;
      if (streamed) {
        reads.emplace_back(location, FileReadTarget::TotalSize(targets));
      }
    }
    if (!streamed) {
      FileSystem::ReadStreamed(handle, targets, location, progress);
      return;
    }
    for (idx_t i = 0; i < targets.size(); i++) {
      {
        absl::MutexLock guard(lock);
        auto let_in = [&]()
                        ABSL_NO_THREAD_SAFETY_ANALYSIS { return arrived > i; };
        lock.Await(absl::Condition(&let_in));
        if (failures > 0) {
          failures--;
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                          ERR_MSG("injected read failure"));
        }
      }
      if (targets[i].data) {
        LocalFileSystem::Read(handle, targets[i].data,
                              NumericCast<int64_t>(targets[i].size), location);
      }
      location += targets[i].size;
      progress.Filled(i + 1);
    }
  }

  void Arrive(idx_t count) {
    absl::MutexLock guard(lock);
    streams = true;
    arrived = count;
  }

  void Throttle(absl::Duration latency_p, double bandwidth_p) {
    absl::MutexLock guard(lock);
    latency = latency_p;
    bandwidth = bandwidth_p;
  }

  idx_t ReadCount() {
    absl::MutexLock guard(lock);
    return reads.size();
  }

  void AwaitReads(idx_t count) {
    absl::MutexLock guard(lock);
    auto arrived = [&]() ABSL_NO_THREAD_SAFETY_ANALYSIS {
      return reads.size() >= count;
    };
    lock.Await(absl::Condition(&arrived));
  }

  bool AwaitReadsFor(idx_t count, absl::Duration timeout) {
    absl::MutexLock guard(lock);
    auto arrived = [&]() ABSL_NO_THREAD_SAFETY_ANALYSIS {
      return reads.size() >= count;
    };
    return lock.AwaitWithTimeout(absl::Condition(&arrived), timeout);
  }

  void ReleaseRead(idx_t location) {
    absl::MutexLock guard(lock);
    released_reads.insert(location);
  }

  std::vector<std::pair<idx_t, idx_t>> TakeReads() {
    absl::MutexLock guard(lock);
    return std::move(reads);
  }

  void Fail(idx_t count) {
    absl::MutexLock guard(lock);
    failures = count;
  }

  void Hold(bool value) {
    absl::MutexLock guard(lock);
    hold = value;
  }

  std::optional<timestamp_t> GetCacheValidUntil(FileHandle& handle) override {
    absl::MutexLock guard(lock);
    if (no_store) {
      return timestamp_t::ninfinity();
    }
    return std::optional<timestamp_t>();
  }

  void NoStore(bool value) {
    absl::MutexLock guard(lock);
    no_store = value;
  }

  absl::Mutex lock;
  std::vector<std::pair<idx_t, idx_t>> reads ABSL_GUARDED_BY(lock);
  idx_t failures ABSL_GUARDED_BY(lock) = 0;
  bool hold ABSL_GUARDED_BY(lock) = false;
  irs::containers::FlatHashSet<idx_t> released_reads ABSL_GUARDED_BY(lock);
  bool no_store ABSL_GUARDED_BY(lock) = false;
  absl::Duration latency ABSL_GUARDED_BY(lock) = absl::ZeroDuration();
  double bandwidth ABSL_GUARDED_BY(lock) = 0;
  bool streams ABSL_GUARDED_BY(lock) = false;
  idx_t arrived ABSL_GUARDED_BY(lock) = 0;
};

class TestFile {
 public:
  TestFile(const std::filesystem::path& name, idx_t size)
    : path(name.string()) {
    LocalFileSystem fs;
    auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_WRITE |
                                      FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
    std::vector<uint8_t> data(size);
    for (idx_t i = 0; i < size; i++) {
      data[i] = ExpectedByte(i);
    }
    handle->Write(QueryContext(), data.data(), size, 0);
    handle->Sync();
  }
  ~TestFile() {
    LocalFileSystem fs;
    fs.TryRemoveFile(path);
  }

  std::shared_ptr<InputFile> Open(ExternalFileCache& cache,
                                  CountingSourceFileSystem& fs,
                                  const std::string& version = "v1",
                                  bool on_disk = false) const {
    std::shared_ptr<FileHandle> handle = fs.OpenFile(
      path, FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_PARALLEL_ACCESS);
    ExternalFileCacheFileInfo info;
    info.validation.file_size = handle->GetFileSize();
    info.validation.version_tag = version;
    info.on_disk = on_disk;
    return cache.OpenFile(path, info, true, std::move(handle));
  }

  const std::string path;
};

template<typename FILL>
inline void AppendBlocks(const std::shared_ptr<InputFile>& file, idx_t blocks,
                         FILL&& fill) {
  ExternalFileCacheAppender appender(file);
  std::vector<data_t> bytes(BLOCK);
  for (idx_t block = 0; block < blocks; block++) {
    memset(bytes.data(), int(fill(block)), BLOCK);
    appender.Append(bytes.data(), BLOCK);
  }
  appender.Finish();
}

inline bool HoldsExpectedBytesAt(const_data_ptr_t data, idx_t size,
                                 idx_t offset) {
  for (idx_t i = 0; i < size; i++) {
    if (data[i] != ExpectedByte(offset + i)) {
      return false;
    }
  }
  return true;
}

inline bool HoldsExpectedBytesAt(const FilePin& pin, idx_t offset) {
  return HoldsExpectedBytesAt(pin.Ptr(), pin.Size(), offset);
}

template<typename T>
inline T ExpectedValue(idx_t offset) {
  data_t bytes[sizeof(T)];
  for (idx_t i = 0; i < sizeof(T); i++) {
    bytes[i] = ExpectedByte(offset + i);
  }
  return Load<T>(bytes);
}

inline bool HoldsExpectedBytes(const FilePin& pin, idx_t block) {
  return HoldsExpectedBytesAt(pin, block * BLOCK);
}

inline void PrefetchNeeded(ExternalFileCache& cache, InputFile& file,
                           idx_t offset, idx_t size) {
  FileRange range{offset, size};
  cache.Prefetch(file, std::span(&range, 1), ExternalFileCachePrefetch::NEED);
}

class Signal {
 public:
  void Set() {
    absl::MutexLock guard(lock);
    set = true;
  }

  bool AwaitFor(absl::Duration timeout) {
    absl::MutexLock guard(lock);
    auto is_set = [&]() ABSL_NO_THREAD_SAFETY_ANALYSIS { return set; };
    return lock.AwaitWithTimeout(absl::Condition(&is_set), timeout);
  }

 private:
  absl::Mutex lock;
  bool set ABSL_GUARDED_BY(lock) = false;
};

inline idx_t CountFiles(const std::string& directory,
                        const std::string& suffix) {
  LocalFileSystem local;
  if (!local.DirectoryExists(directory)) {
    return 0;
  }
  idx_t count = 0;
  local.ListFiles(directory, [&](const std::string& name, bool is_directory) {
    if (!is_directory && name.ends_with(suffix)) {
      count++;
    }
  });
  return count;
}

inline void WriteBlocks(ExternalFileCacheAppender& appender, idx_t size) {
  std::vector<data_t> bytes(size);
  for (idx_t i = 0; i < size; i++) {
    bytes[i] = ExpectedByte(i);
  }
  appender.Append(bytes.data(), size);
}
inline void PublishVersion(ExternalFileCache& cache, const std::string& path,
                           idx_t size) {
  ExternalFileCacheAppender appender(cache.CreateWrittenFile(path));
  WriteBlocks(appender, size);
  appender.Finish("v1", Timestamp::FromEpochSeconds(1700000000));
}

struct NoWorkers {
  NoWorkers() { EXPECT_FALSE(irs::Runtime::Get().Scheduler().HasWorkers()); }

  tests::ScopedSetting external{"external_threads", Value::UBIGINT(1)};
  tests::WorkerThreads threads{1};
};

struct SpillSize {
  explicit SpillSize(idx_t bytes) { limit = bytes; }
  ~SpillSize() { limit = before; }
  idx_t& limit =
    irs::Runtime::Get().Config().options.external_file_cache_spill_size;
  const idx_t before = limit;
};

}  // namespace duckdb::cache_test
