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

<<<<<<< HEAD
#include <absl/cleanup/cleanup.h>
#include <absl/synchronization/mutex.h>
#include <absl/time/time.h>

#include <memory>
#include <optional>
#include <string>
#include <thread>
=======
#include <absl/synchronization/notification.h>

#include <memory>
>>>>>>> origin/main
#include <vector>

#include "iresearch/io/files/async_write_queue.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
<<<<<<< HEAD
#include "tests/iresearch/hook_file_system.hpp"
=======
#include "iresearch/utils/memory/optional_ptr.hpp"
>>>>>>> origin/main
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

constexpr duckdb::idx_t kMiB = duckdb::idx_t{1} << 20;
constexpr duckdb::idx_t kFullRequest =
  duckdb::AsyncWriteQueue::MAX_MERGED_BYTES + 1;
constexpr absl::Duration kPatience = absl::Minutes(1);

class Bytes final : public duckdb::AsyncWritePayload {
 public:
  explicit Bytes(std::string bytes) : _bytes{std::move(bytes)} {}
  explicit Bytes(duckdb::idx_t size) : _bytes(size, 'x') {}

  duckdb::data_ptr_t Ptr() final {
    return reinterpret_cast<duckdb::data_ptr_t>(_bytes.data());
  }
  duckdb::idx_t Size() const final { return _bytes.size(); }

 private:
  std::string _bytes;
};

class UnreadableHalf final : public duckdb::AsyncWritePayload {
 public:
  duckdb::data_ptr_t Ptr() final {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR), ERR_MSG("unreadable payload"));
  }
  duckdb::idx_t Size() const final {
    return duckdb::AsyncWriteQueue::REMOTE_WRITE_BYTES / 2;
  }
};

<<<<<<< HEAD
class Uploads final : public tests::HookFileSystem {
 public:
  Uploads() : HookFileSystem{irs::Runtime::Get().Files()} {}
=======
class FailingSecondWrite final : public duckdb::AsyncWriteTarget {
 public:
  void Write(duckdb::data_ptr_t, duckdb::idx_t, duckdb::idx_t offset) final {
    all_queued.WaitForNotification();
    if (offset == 1) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR), ERR_MSG("failed write"));
    }
  }

  absl::Notification all_queued;
};

}  // namespace
>>>>>>> origin/main

  duckdb::FileWriteMode GetWriteMode(duckdb::FileHandle&) final {
    return duckdb::FileWriteMode::CONCURRENT_SEQUENTIAL;
  }

  void Write(duckdb::FileHandle&, void*, int64_t size,
             duckdb::idx_t offset) final {
    absl::MutexLock lock{&_mutex};
    const auto admitted = [&] { return offset == _admitted; };
    if (!_mutex.AwaitWithTimeout(absl::Condition{&admitted}, kPatience)) {
      ADD_FAILURE() << "the write before offset " << offset << " never came";
      return;
    }
    _admitted += static_cast<duckdb::idx_t>(size);
    _sizes.push_back(static_cast<duckdb::idx_t>(size));
    ++_active;
    const auto released = [&] { return !_held; };
    _mutex.Await(absl::Condition{&released});
    --_active;
    if (_refusing) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR), ERR_MSG("refused upload"));
    }
  }

  [[nodiscard]] auto Hold() {
    absl::MutexLock lock{&_mutex};
    _held = true;
    return absl::Cleanup{[this] { Release(); }};
  }

  void Release(bool refusing = false) {
    absl::MutexLock lock{&_mutex};
    _held = false;
    _refusing = refusing;
  }

  bool AwaitActive(size_t count) {
    absl::MutexLock lock{&_mutex};
    const auto active = [&] { return _active == count; };
    return _mutex.AwaitWithTimeout(absl::Condition{&active}, kPatience);
  }

  size_t Active() {
    absl::MutexLock lock{&_mutex};
    return _active;
  }

  std::vector<duckdb::idx_t> Sizes() {
    absl::MutexLock lock{&_mutex};
    return _sizes;
  }

 private:
  absl::Mutex _mutex;
  std::vector<duckdb::idx_t> _sizes;
  duckdb::idx_t _admitted = 0;
  size_t _active = 0;
  bool _held = false;
  bool _refusing = false;
};

class AsyncWriteQueueTest : public TestBase {
 protected:
  std::unique_ptr<duckdb::FileHandle> Create(duckdb::FileSystem& files) {
    return files.OpenFile(Path(),
                          duckdb::FileFlags::FILE_FLAGS_WRITE |
                            duckdb::FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
  }

  std::string Path() const { return (test_dir() / "written").string(); }

  duckdb::ClientContext _context;
};

TEST_F(AsyncWriteQueueTest, ARequestThatCannotBeMergedFailsTheStream) {
  Uploads uploads;
  const auto file = Create(uploads);
  duckdb::AsyncWriteQueue queue{_context, *file, false};
  queue.Push(std::make_unique<UnreadableHalf>());
  queue.Push(std::make_unique<UnreadableHalf>());
  queue.Push(std::make_unique<Bytes>(kFullRequest));
  EXPECT_THROW(queue.WaitAll(), irs::IoError);
  EXPECT_THROW(queue.Push(std::make_unique<Bytes>(1)), irs::IoError);
  EXPECT_TRUE(uploads.Sizes().empty());
}

<<<<<<< HEAD
TEST_F(AsyncWriteQueueTest, SmallWritesAreMergedAndTheLastOnesWaitForTheEnd) {
  Uploads uploads;
  const auto file = Create(uploads);
  duckdb::AsyncWriteQueue queue{_context, *file, false};
  for (size_t i = 0; i != 7; ++i) {
    queue.Push(std::make_unique<Bytes>(kMiB));
  }
  queue.ApplyBackpressure();
  EXPECT_TRUE(uploads.Sizes().empty());
  const auto held = uploads.Hold();
  queue.Push(std::make_unique<Bytes>(kMiB));
  queue.ApplyBackpressure();
  ASSERT_TRUE(uploads.AwaitActive(1));
  queue.Push(std::make_unique<Bytes>(100));
  queue.Push(std::make_unique<Bytes>(0));
  queue.ApplyBackpressure();
  uploads.Release();
  queue.WaitAll();
  EXPECT_EQ(uploads.Sizes(), (std::vector<duckdb::idx_t>{8 * kMiB, 100}));
}

TEST_F(AsyncWriteQueueTest, UploadsOverlapAndAreAdmittedInOrder) {
  const tests::ScopedSetting threads{"async_threads", duckdb::Value::BIGINT(2)};
  Uploads uploads;
  const auto file = Create(uploads);
  duckdb::AsyncWriteQueue queue{_context, *file, false};
  const auto held = uploads.Hold();
  const std::vector<duckdb::idx_t> sizes{kFullRequest, kFullRequest + 1,
                                         kFullRequest + 2};
  for (const auto size : sizes) {
    queue.Push(std::make_unique<Bytes>(size));
  }
  queue.ApplyBackpressure();
  ASSERT_TRUE(uploads.AwaitActive(2));
  EXPECT_EQ(uploads.Sizes().size(), 2);
  uploads.Release();
  queue.WaitAll();
  EXPECT_EQ(uploads.Sizes(), sizes);
}

TEST_F(AsyncWriteQueueTest, NothingIsWrittenAfterAFailedWrite) {
  const tests::ScopedSetting threads{"async_threads", duckdb::Value::BIGINT(1)};
  Uploads uploads;
  const auto file = Create(uploads);
  duckdb::AsyncWriteQueue queue{_context, *file, false};
  const auto held = uploads.Hold();
  queue.Push(std::make_unique<Bytes>(kFullRequest));
  queue.ApplyBackpressure();
  ASSERT_TRUE(uploads.AwaitActive(1));
  queue.Push(std::make_unique<Bytes>(kFullRequest));
  uploads.Release(true);
  EXPECT_THROW(queue.WaitAll(), irs::IoError);
  EXPECT_THROW(queue.Push(std::make_unique<Bytes>(1)), irs::IoError);
  EXPECT_THROW(queue.ApplyBackpressure(), irs::IoError);
  EXPECT_EQ(uploads.Sizes().size(), 1);
}

TEST_F(AsyncWriteQueueTest, AnAbandonedQueueFinishesItsWriteAndDropsTheRest) {
  const tests::ScopedSetting threads{"async_threads", duckdb::Value::BIGINT(1)};
  Uploads uploads;
  const auto file = Create(uploads);
  std::optional<duckdb::AsyncWriteQueue> queue;
  queue.emplace(_context, *file, false);
  const auto held = uploads.Hold();
  queue->Push(std::make_unique<Bytes>(kFullRequest));
  queue->ApplyBackpressure();
  ASSERT_TRUE(uploads.AwaitActive(1));
  queue->Push(std::make_unique<Bytes>(100));
  std::thread release{[&] { uploads.Release(); }};
  queue.reset();
  EXPECT_EQ(uploads.Active(), 0);
  EXPECT_EQ(uploads.Sizes().size(), 1);
  release.join();
}

TEST_F(AsyncWriteQueueTest, ALocalFileIsWrittenInOrder) {
  auto& files = irs::Runtime::Get().Files();
  std::string expected;
  {
    const auto file = Create(files);
    duckdb::AsyncWriteQueue queue{_context, *file, true};
    for (size_t i = 0; i != 2000; ++i) {
      std::string bytes(i % 7 == 0 ? 70'000 : i % 100 + 1,
                        static_cast<char>('a' + i % 26));
      expected += bytes;
      queue.Push(std::make_unique<Bytes>(std::move(bytes)));
      if (i % 10 == 0) {
        queue.ApplyBackpressure();
      }
    }
    queue.WaitAll();
    file->Close();
  }
  const auto file = files.OpenFile(Path(), duckdb::FileFlags::FILE_FLAGS_READ);
  std::string written(file->GetFileSize(), '\0');
  file->Read(written.data(), written.size(), 0);
  EXPECT_TRUE(written == expected);
}

}  // namespace
=======
TEST(AsyncWriteQueueTest, EveryRequestBehindAFailedOneIsTold) {
  FailingSecondWrite target;
  duckdb::ClientContext context;
  duckdb::AsyncWriteQueue queue{context, target, true, false};
  ASSERT_TRUE(queue.IsAsync());
  std::vector<duckdb::idx_t> told;
  const auto completion =
    [&](duckdb::idx_t offset, duckdb::idx_t size,
        duckdb::optional_ptr<const irs::pg::SqlErrorData> error) {
      told.push_back(offset);
      EXPECT_EQ(size, 1);
      EXPECT_EQ(static_cast<bool>(error), offset != 0);
      if (offset == 2) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("failed completion"));
      }
    };
  for (duckdb::idx_t offset = 0; offset < 4; ++offset) {
    queue.Submit(
      {std::make_unique<duckdb::StringPayload>("x"), offset, completion});
  }
  target.all_queued.Notify();
  EXPECT_THROW(queue.Close(), irs::IoError);
  EXPECT_EQ(told, (std::vector<duckdb::idx_t>{0, 1, 2, 3}));
}
>>>>>>> origin/main
