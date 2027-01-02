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

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/synchronization/mutex.h>
#include <absl/synchronization/notification.h>
#include <absl/time/time.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <fstream>
#include <future>
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/io/files/local_file_system.hpp"
#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/session/connection.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace duckdb {
namespace {

enum class Mode : uint8_t {
  ShortRead,
  SniffFailure,
  ParquetFailure,
};

class BoundaryFiles final : public LocalFileSystem {
 public:
  explicit BoundaryFiles(std::string prefix, Mode mode)
    : _prefix{std::move(prefix)}, _mode{mode} {}
  std::string GetName() const final { return "BoundaryFiles"; }
  bool CanHandleFile(const std::string& path) final {
    return path.starts_with(_prefix);
  }
  bool IsLocalFileSystem() const final { return _mode != Mode::ParquetFailure; }
  bool OnDiskFile(FileHandle& handle) final {
    return _mode != Mode::ParquetFailure && LocalFileSystem::OnDiskFile(handle);
  }
  bool CanSeek(FileHandle&) final { return _mode == Mode::ParquetFailure; }

  std::unique_ptr<FileHandle> OpenFile(const std::string& path,
                                       FileOpenFlags flags,
                                       optional_ptr<FileOpener> opener) final {
    auto handle = LocalFileSystem::OpenFile(path, flags, opener);
    if (_mode == Mode::SniffFailure) {
      absl::MutexLock lock(_mutex);
      _positions[handle.get()] = 0;
    }
    return handle;
  }

  int64_t Read(FileHandle& handle, void* buffer, int64_t bytes) final {
    ++reads;
    if (_mode == Mode::SniffFailure) {
      absl::MutexLock lock(_mutex);
      auto& position = _positions.at(&handle);
      if (position + bytes > fail_after && failures.fetch_add(1) == 0) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                        ERR_MSG("injected sniffer read failure"));
      }
      const auto count = LocalFileSystem::Read(handle, buffer, bytes);
      position += count;
      return count;
    }
    if (_mode == Mode::ShortRead) {
      bytes = std::min<int64_t>(bytes, 7);
    }
    return LocalFileSystem::Read(handle, buffer, bytes);
  }

  bool TryReadWithoutWaiting(FileHandle&, void*, idx_t, idx_t) final {
    return false;
  }

  void ReadScattered(FileHandle& handle,
                     std::span<const FileReadTarget> targets,
                     idx_t location) final {
    FileSystem::ReadScattered(handle, targets, location);
  }

  void Read(FileHandle& handle, void* buffer, int64_t bytes,
            idx_t location) final {
    ++reads;
    if (_mode == Mode::ParquetFailure &&
        location <
          static_cast<idx_t>(LocalFileSystem::GetFileSize(handle)) / 2) {
      ++failures;
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                      ERR_MSG("injected read-ahead I/O failure"));
    }
    LocalFileSystem::Read(handle, buffer, bytes, location);
  }

  std::atomic<idx_t> reads{0};
  std::atomic<idx_t> failures{0};
  std::atomic<idx_t> fail_after{std::numeric_limits<idx_t>::max()};

 private:
  std::string _prefix;
  Mode _mode;
  absl::Mutex _mutex;
  irs::containers::FlatHashMap<const FileHandle*, idx_t> _positions
    ABSL_GUARDED_BY(_mutex);
};

class ReadBoundaryTest : public TestBase {
 protected:
  std::string Path(std::string_view suffix) {
    return (test_dir() / suffix).string();
  }

  template<typename F>
  void WithFiles(Mode mode, F test) {
    auto owner = std::make_unique<BoundaryFiles>(Path("edge_"), mode);
    auto& files = *owner;
    auto& runtime = irs::Runtime::Get().Files();
    runtime.RegisterSubSystem(std::move(owner));
    absl::Cleanup unregister = [&] {
      runtime.UnregisterSubSystem(files.GetName());
    };
    test(files);
  }
};

TEST_F(ReadBoundaryTest, SevenByteReadsSplitUtf16UnitsAndSurrogatePairs) {
  const auto path = Path("edge_utf16.csv");
  std::ofstream out{path, std::ios::binary};
  const auto write = [&](std::u16string_view text) {
    for (const auto unit : text) {
      out.put(static_cast<char>(unit & 0xff));
      out.put(static_cast<char>(unit >> 8));
    }
  };
  write(u"i,s\n");
  for (int i = 0; i < 1000; ++i) {
    write(std::u16string(1, static_cast<char16_t>(u'0' + i % 10)) +
          u",é\U0001F600x\n");
  }
  out.close();
  ASSERT_TRUE(out);
  Connection con;
  WithFiles(Mode::ShortRead, [&](BoundaryFiles& files) {
    auto result =
      con.Query(absl::StrCat("SELECT count(*), count(*) FILTER (WHERE "
                             "s='é\U0001F600x') FROM read_csv('",
                             path,
                             "', encoding='utf-16le', header=true, "
                             "columns={'i':'INTEGER','s':'VARCHAR'})"));
    result->ThrowIfError();
    EXPECT_GT(files.reads.load(), 1000);
    EXPECT_EQ(result->Collection().GetValue(0, 0), Value::BIGINT(1000));
    EXPECT_EQ(result->Collection().GetValue(1, 0), Value::BIGINT(1000));
  });
}

TEST_F(ReadBoundaryTest, SniffFailureReachesTheCallerAndTheNextQueryRecovers) {
  const auto path = Path("edge_sniffer.csv");
  Connection con;
  con
    .Query(absl::StrCat("COPY (SELECT lpad(i::VARCHAR, 6, '0') AS a, "
                        "lpad((2*i)::VARCHAR, 6, '0') AS b "
                        "FROM range(10000) t(i)) TO '",
                        path, "' (HEADER false)"))
    ->ThrowIfError();
  const auto sql =
    absl::StrCat("SELECT count(*), sum(column0::BIGINT) FROM read_csv('", path,
                 "', header=false, buffer_size=1024)");
  WithFiles(Mode::SniffFailure, [&](BoundaryFiles& files) {
    for (const int threads : {1, 4}) {
      con.Query(absl::StrCat("SET threads=", threads))->ThrowIfError();
      for (const auto boundary : {8192, 40960}) {
        files.fail_after = boundary;
        files.failures = 0;
        auto result = con.Query(sql);
        EXPECT_GT(files.failures.load(), 0);
        ASSERT_TRUE(result->HasError());
        EXPECT_TRUE(
          result->GetError().contains("injected sniffer read failure"))
          << result->GetError();
      }
    }
    files.fail_after = std::numeric_limits<idx_t>::max();
    auto result = con.Query(sql);
    result->ThrowIfError();
    EXPECT_EQ(result->Collection().GetValue(0, 0), Value::BIGINT(10000));
    EXPECT_EQ(result->Collection().GetValue(1, 0).ToString(), "49995000");
  });
}

TEST_F(ReadBoundaryTest,
       ReadAheadFailureFinishesWithAnErrorWhileTheAsyncWorkerIsBusy) {
  const tests::ScopedSetting async_threads{"async_threads", Value::BIGINT(1)};
  Connection con;
  con.Query("SET threads=1")->ThrowIfError();
  con.Query("SET async_threads=1")->ThrowIfError();
  con.Query("SET read_ahead_depth=64")->ThrowIfError();
  std::string paths;
  for (const auto* name :
       {"edge_a.parquet", "edge_b.parquet", "edge_c.parquet"}) {
    const auto path = Path(name);
    con
      .Query(absl::StrCat(
        "COPY (SELECT hash(i) AS h, i FROM range(400000) t(i)) TO '", path,
        "' (FORMAT parquet)"))
      ->ThrowIfError();
    absl::StrAppend(&paths, paths.empty() ? "'" : ", '", path, "'");
  }
  WithFiles(Mode::ParquetFailure, [&](BoundaryFiles& files) {
    absl::Notification started;
    absl::Notification release;
    TaskExecutor blocker{*con.context, TaskSchedulerType::ASYNC};
    blocker.ScheduleTask(
      [&] {
        started.Notify();
        release.WaitForNotification();
      },
      "OccupyAsyncWorker");
    absl::Cleanup finish = [&] { release.Notify(); };
    ASSERT_TRUE(started.WaitForNotificationWithTimeout(absl::Seconds(10)));
    auto pending = std::async(std::launch::async, [&] {
      return con.Query(
        absl::StrCat("SELECT sum(h) FROM read_parquet([", paths, "])"));
    });
    const auto ready = pending.wait_for(std::chrono::seconds(30));
    if (ready != std::future_status::ready) {
      con.Interrupt();
      std::move(finish).Invoke();
    }
    auto result = pending.get();
    ASSERT_EQ(ready, std::future_status::ready);
    EXPECT_GT(files.failures.load(), 0) << files.reads.load() << " reads";
    ASSERT_TRUE(result->HasError());
    EXPECT_TRUE(result->GetError().contains("injected read-ahead I/O failure"))
      << result->GetError();
  });
}

}  // namespace
}  // namespace duckdb
