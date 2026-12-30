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
#include <absl/synchronization/mutex.h>
#include <absl/time/time.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <exception>
#include <functional>
#include <limits>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "iresearch/io/files/async_memory_governor.hpp"
#include "iresearch/io/files/async_write_queue.hpp"
#include "iresearch/io/files/buffered_file_writer.hpp"
#include "iresearch/io/files/compressed_file_system.hpp"
#include "iresearch/io/files/local_file_system.hpp"
#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/formats/copy/async_file_writer.hpp"
#include "server/formats/copy/file_writer.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace duckdb {

class ManagedAsyncWriteQueueTest {
 public:
  static bool TryAdopt(ManagedAsyncWriteQueue& queue,
                       AsyncWriteRequest& request,
                       irs::pg::SqlErrorData& error) {
    return queue.TryAdoptAccountedWrite(request, error) ==
           ManagedAsyncWriteQueue::AccountedWriteAdoption::ACCEPTED;
  }

  static void Submit(ManagedAsyncWriteQueue& queue, AsyncWriteRequest request) {
    AddExternalPendingBytes(queue, request.Size());
    irs::pg::SqlErrorData error;
    if (!TryAdopt(queue, request, error)) {
      DiscardExternalPendingBytes(queue, request.Size());
      irs::ThrowSqlError(std::move(error));
    }
    queue.SchedulePendingWrites(ManagedAsyncWriteQueue::SchedulePolicy::FORCE);
  }

  static void AddExternalPendingBytes(ManagedAsyncWriteQueue& queue,
                                      idx_t size) {
    queue.AddExternalPendingBytes(size);
  }

  static void DiscardExternalPendingBytes(ManagedAsyncWriteQueue& queue,
                                          idx_t size) {
    queue.DiscardExternalPendingBytes(size);
  }

  static idx_t ExternalPendingBytes(ManagedAsyncWriteQueue& queue) {
    absl::MutexLock guard(queue.lock);
    return queue.external_pending_bytes;
  }

  static idx_t PendingBytes(ManagedAsyncWriteQueue& queue) {
    absl::MutexLock guard(queue.lock);
    return queue.pending_bytes;
  }
  static ManagedAsyncWriteQueue& UnderlyingQueue(
    ManagedAsyncWriteStreamQueue& queue) {
    return *queue.write_queue;
  }

  static bool WaitForClosed(ManagedAsyncWriteQueue& queue) {
    absl::MutexLock guard(queue.lock);
    return queue.lock.AwaitWithTimeout(absl::Condition(&queue.closed),
                                       absl::Seconds(5));
  }

  static idx_t PendingBytes(ManagedAsyncWriteStreamQueue& queue) {
    absl::MutexLock guard(queue.lock);
    return queue.pending_bytes;
  }

  static bool TryCompletionRefill(ManagedAsyncWriteStreamQueue& queue) {
    if (!queue.submission_lock.TryLock()) {
      return false;
    }
    queue.submission_lock.Unlock();
    queue.SchedulePendingWritesInternal();
    return true;
  }
};

namespace {

class FailingInitializeStreamWrapper : public StreamWrapper {
 public:
  void Initialize(QueryContext, CompressedFile&, bool) override {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_IO_ERROR),
      ERR_MSG("Injected compressed stream initialization failure"));
  }

  bool Read(StreamData&) override { return true; }

  void Write(CompressedFile&, StreamData&, data_ptr_t, int64_t) override {}

  void Close() override {}
};

class FailingInitializeCompressedFileSystem : public CompressedFileSystem {
 public:
  std::string GetName() const override {
    return "FailingInitializeCompressedFileSystem";
  }
  FileCompressionType GetCompressionType() override {
    return FileCompressionType("failing_initialize");
  }

  std::unique_ptr<StreamWrapper> CreateStream() override {
    return std::make_unique<FailingInitializeStreamWrapper>();
  }

  idx_t InBufferSize() override { return 64; }

  idx_t OutBufferSize() override { return 64; }
};

class TrackingWriteFileSystem : public LocalFileSystem {
 public:
  explicit TrackingWriteFileSystem(bool local_file_p = true)
    : local_file(local_file_p) {}

  std::string GetName() const override { return "TrackingWriteFileSystem"; }

  bool IsLocalFileSystem() const override { return local_file; }

  bool OnDiskFile(FileHandle&) override { return local_file; }

  int64_t Write(FileHandle& handle, void* buffer, int64_t nr_bytes) override {
    if (fail_writes) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                      ERR_MSG("Injected async write failure"));
    }
    RecordWrite(nr_bytes, std::numeric_limits<idx_t>::max());
    return LocalFileSystem::Write(handle, buffer, nr_bytes);
  }

  void Write(FileHandle& handle, void* buffer, int64_t nr_bytes,
             idx_t location) override {
    if (nr_bytes == 0) {
      LocalFileSystem::Write(handle, buffer, nr_bytes, location);
      return;
    }
    if (fail_writes) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                      ERR_MSG("Injected async write failure"));
    }
    RecordWrite(nr_bytes, location);
    LocalFileSystem::Write(handle, buffer, nr_bytes, location);
  }

  FileWriteMode GetWriteMode(FileHandle& handle) override {
    if (fail_get_write_mode) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                      ERR_MSG("Injected write mode failure"));
    }
    return LocalFileSystem::GetWriteMode(handle);
  }

  void AbortFileWrite(FileHandle& handle) override {
    abort_count++;
    LocalFileSystem::AbortFileWrite(handle);
    if (fail_abort) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                      ERR_MSG("Injected abort failure"));
    }
  }

  idx_t AbortCount() const { return abort_count.load(); }

 protected:
  void RecordWrite(int64_t nr_bytes, idx_t location) {
    absl::MutexLock guard(lock);
    write_sizes.push_back(UnsafeNumericCast<idx_t>(nr_bytes));
    write_offsets.push_back(location);
  }

 public:
  absl::Mutex lock;
  std::vector<idx_t> write_sizes;
  std::vector<idx_t> write_offsets;
  bool fail_writes = false;
  bool fail_get_write_mode = false;
  bool fail_abort = false;

 private:
  bool local_file;
  std::atomic<idx_t> abort_count{0};
};

class SizeMismatchWriteFileSystem : public TrackingWriteFileSystem {
 public:
  explicit SizeMismatchWriteFileSystem(int64_t size_difference_p)
    : size_difference(size_difference_p) {}

  void Write(FileHandle& handle, void* buffer, int64_t nr_bytes,
             idx_t location) override {
    TrackingWriteFileSystem::Write(handle, buffer, nr_bytes, location);
    LocalFileSystem::Truncate(
      handle, NumericCast<int64_t>(location) + nr_bytes + size_difference);
  }

 private:
  int64_t size_difference;
};

class PublishingFileHandle : public FileHandle {
 public:
  PublishingFileHandle(FileSystem& fs, const std::string& path,
                       FileOpenFlags flags, std::atomic<idx_t>& publish_count_p,
                       bool& fail_close_after_publish_p)
    : FileHandle(fs, path, flags),
      publish_count(publish_count_p),
      fail_close_after_publish(fail_close_after_publish_p) {}

  void Close() override {
    if (finished) {
      return;
    }
    finished = true;
    publish_count++;
    if (fail_close_after_publish) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                      ERR_MSG("Injected ambiguous publish failure"));
    }
  }

  void Abort() { finished = true; }

 private:
  std::atomic<idx_t>& publish_count;
  bool& fail_close_after_publish;
  bool finished = false;
};

class PublishingWriteFileSystem : public LocalFileSystem {
 public:
  std::unique_ptr<FileHandle> OpenFile(
    const std::string& path, FileOpenFlags flags,
    optional_ptr<FileOpener> = nullptr) override {
    return std::make_unique<PublishingFileHandle>(
      *this, path, flags, publish_count, fail_close_after_publish);
  }

  bool IsLocalFileSystem() const override { return false; }

  bool OnDiskFile(FileHandle&) override { return false; }

  FileWriteMode GetWriteMode(FileHandle&) override {
    return FileWriteMode::SEQUENTIAL;
  }

  int64_t Write(FileHandle&, void*, int64_t nr_bytes) override {
    if (fail_writes) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                      ERR_MSG("Injected publishing write failure"));
    }
    written_bytes += UnsafeNumericCast<idx_t>(nr_bytes);
    return nr_bytes;
  }

  void Write(FileHandle&, void*, int64_t nr_bytes, idx_t) override {
    if (fail_writes) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                      ERR_MSG("Injected publishing write failure"));
    }
    written_bytes += UnsafeNumericCast<idx_t>(nr_bytes);
  }

  void AbortFileWrite(FileHandle& handle) override {
    abort_count++;
    downCast<PublishingFileHandle>(handle).Abort();
  }

  std::atomic<idx_t> publish_count{0};
  std::atomic<idx_t> abort_count{0};
  std::atomic<idx_t> written_bytes{0};
  bool fail_writes = false;
  bool fail_close_after_publish = false;
};

class PartialSequentialWriteFileSystem : public TrackingWriteFileSystem {
 public:
  int64_t Write(FileHandle& handle, void* buffer, int64_t nr_bytes) override {
    if (return_negative) {
      return -1;
    }
    return TrackingWriteFileSystem::Write(handle, buffer,
                                          std::min<int64_t>(nr_bytes, 2));
  }

  FileWriteMode GetWriteMode(FileHandle&) override {
    return FileWriteMode::SEQUENTIAL;
  }

 public:
  bool return_negative = false;
};

class BlockingWriteFileSystem : public TrackingWriteFileSystem {
 public:
  explicit BlockingWriteFileSystem(FileWriteMode write_mode_p,
                                   bool local_file_p = true)
    : TrackingWriteFileSystem(local_file_p), write_mode(write_mode_p) {}

  void Write(FileHandle& handle, void* buffer, int64_t nr_bytes,
             idx_t location) override {
    if (write_mode == FileWriteMode::SEQUENTIAL) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Injected missing positional write support"));
    }
    if (nr_bytes == 0) {
      TrackingWriteFileSystem::Write(handle, buffer, nr_bytes, location);
      return;
    }

    EnterWrite();
    try {
      TrackingWriteFileSystem::Write(handle, buffer, nr_bytes, location);
      LeaveWrite();
    } catch (...) {
      LeaveWrite();
      throw;
    }
  }

  FileWriteMode GetWriteMode(FileHandle& handle) override { return write_mode; }

  int64_t Write(FileHandle& handle, void* buffer, int64_t nr_bytes) override {
    EnterWrite();
    try {
      auto result = TrackingWriteFileSystem::Write(handle, buffer, nr_bytes);
      LeaveWrite();
      return result;
    } catch (...) {
      LeaveWrite();
      throw;
    }
  }

  bool WaitForBlockedWrites(idx_t count) {
    absl::MutexLock guard(block_lock);
    auto reached = [&] { return blocked_writes >= count; };
    return block_lock.AwaitWithTimeout(absl::Condition(&reached),
                                       absl::Seconds(5));
  }

  idx_t BlockedWrites() {
    absl::MutexLock guard(block_lock);
    return blocked_writes;
  }

  void ReleaseWrites() {
    absl::MutexLock guard(block_lock);
    release_writes = true;
  }

  idx_t MaxActiveWrites() {
    absl::MutexLock guard(block_lock);
    return max_active_writes;
  }

 private:
  void EnterWrite() {
    absl::MutexLock guard(block_lock);
    active_writes++;
    max_active_writes = std::max(max_active_writes, active_writes);
    blocked_writes++;
    block_lock.Await(absl::Condition(&release_writes));
  }

  void LeaveWrite() {
    absl::MutexLock guard(block_lock);
    D_ASSERT(active_writes > 0);
    active_writes--;
  }

 private:
  const FileWriteMode write_mode;

  absl::Mutex block_lock;
  idx_t active_writes = 0;
  idx_t max_active_writes = 0;
  idx_t blocked_writes = 0;
  bool release_writes = false;
};

class NonPositionalWriteFileSystem : public TrackingWriteFileSystem {
 public:
  explicit NonPositionalWriteFileSystem(bool local_file_p = true)
    : TrackingWriteFileSystem(local_file_p) {}

  void Write(FileHandle&, void*, int64_t, idx_t) override {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Injected missing positional write support"));
  }

  FileWriteMode GetWriteMode(FileHandle&) override {
    return FileWriteMode::SEQUENTIAL;
  }
};

class SequentialExplicitOffsetWriteFileSystem : public BlockingWriteFileSystem {
 public:
  SequentialExplicitOffsetWriteFileSystem()
    : BlockingWriteFileSystem(FileWriteMode::SEQUENTIAL, false) {}

  void Write(FileHandle& handle, void* buffer, int64_t nr_bytes,
             idx_t location) override {
    if (nr_bytes == 0) {
      return;
    }
    if (location != next_write_offset) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Injected non-sequential write"));
    }
    next_write_offset += UnsafeNumericCast<idx_t>(nr_bytes);
    BlockingWriteFileSystem::Write(handle, buffer, nr_bytes);
  }

  int64_t Write(FileHandle& handle, void* buffer, int64_t nr_bytes) override {
    return BlockingWriteFileSystem::Write(handle, buffer, nr_bytes);
  }

 private:
  idx_t next_write_offset = 0;
};

class ConcurrentSequentialWriteFileSystem : public TrackingWriteFileSystem {
 public:
  explicit ConcurrentSequentialWriteFileSystem(
    bool block_backend_writes_p = true)
    : TrackingWriteFileSystem(false),
      block_backend_writes(block_backend_writes_p) {}

  FileWriteMode GetWriteMode(FileHandle&) override {
    return FileWriteMode::CONCURRENT_SEQUENTIAL;
  }

  void Write(FileHandle& handle, void* buffer, int64_t nr_bytes,
             idx_t location) override {
    if (nr_bytes == 0) {
      TrackingWriteFileSystem::Write(handle, buffer, nr_bytes, location);
      return;
    }

    auto write_size = UnsafeNumericCast<idx_t>(nr_bytes);
    {
      absl::MutexLock guard(state_lock);
      auto admitted = [&] { return location == next_admission_offset; };
      if (!state_lock.AwaitWithTimeout(absl::Condition(&admitted),
                                       absl::Seconds(5))) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG(
            "Concurrent-sequential write was not admitted in stream order"));
      }
      admitted_offsets.push_back(location);
      next_admission_offset += write_size;
      active_backend_writes++;
      max_active_backend_writes =
        std::max(max_active_backend_writes, active_backend_writes);
      entered_backend_writes++;
      if (block_backend_writes) {
        auto released = [&] {
          return release_all_writes || IsReleased(location);
        };
        state_lock.Await(absl::Condition(&released));
      }
    }

    try {
      TrackingWriteFileSystem::Write(handle, buffer, nr_bytes, location);
      absl::MutexLock guard(state_lock);
      D_ASSERT(active_backend_writes > 0);
      active_backend_writes--;
      completed_offsets.push_back(location);
    } catch (...) {
      {
        absl::MutexLock guard(state_lock);
        D_ASSERT(active_backend_writes > 0);
        active_backend_writes--;
      }
      throw;
    }
  }

  bool WaitForBackendWrites(idx_t count) {
    absl::MutexLock guard(state_lock);
    auto reached = [&] { return entered_backend_writes >= count; };
    return state_lock.AwaitWithTimeout(absl::Condition(&reached),
                                       absl::Seconds(5));
  }

  bool WaitForCompletedWrites(idx_t count) {
    absl::MutexLock guard(state_lock);
    auto reached = [&] { return completed_offsets.size() >= count; };
    return state_lock.AwaitWithTimeout(absl::Condition(&reached),
                                       absl::Seconds(5));
  }

  void ReleaseWrite(idx_t offset) {
    absl::MutexLock guard(state_lock);
    released_offsets.push_back(offset);
  }

  void ReleaseAllWrites() {
    absl::MutexLock guard(state_lock);
    release_all_writes = true;
  }

  idx_t EnteredBackendWrites() {
    absl::MutexLock guard(state_lock);
    return entered_backend_writes;
  }

  idx_t MaxActiveBackendWrites() {
    absl::MutexLock guard(state_lock);
    return max_active_backend_writes;
  }

  std::vector<idx_t> AdmittedOffsets() {
    absl::MutexLock guard(state_lock);
    return admitted_offsets;
  }

  std::vector<idx_t> CompletedOffsets() {
    absl::MutexLock guard(state_lock);
    return completed_offsets;
  }

 private:
  bool IsReleased(idx_t offset) const {
    for (auto released_offset : released_offsets) {
      if (released_offset == offset) {
        return true;
      }
    }
    return false;
  }

 private:
  const bool block_backend_writes;
  absl::Mutex state_lock;
  std::vector<idx_t> admitted_offsets;
  std::vector<idx_t> released_offsets;
  std::vector<idx_t> completed_offsets;
  idx_t next_admission_offset = 0;
  idx_t entered_backend_writes = 0;
  idx_t active_backend_writes = 0;
  idx_t max_active_backend_writes = 0;
  bool release_all_writes = false;
};

class FailingBlockedWriteFileSystem : public TrackingWriteFileSystem {
 public:
  FailingBlockedWriteFileSystem() : TrackingWriteFileSystem(false) {}

  std::string GetName() const override {
    return "FailingBlockedWriteFileSystem";
  }

  void Write(FileHandle& handle, void* buffer, int64_t nr_bytes,
             idx_t location) override {
    if (nr_bytes == 0) {
      TrackingWriteFileSystem::Write(handle, buffer, nr_bytes, location);
      return;
    }

    idx_t write_id;
    {
      absl::MutexLock guard(block_lock);
      write_id = ++entered_writes;
      if (write_id == 1) {
        block_lock.Await(absl::Condition(&fail_first_write));
      } else if (write_id == 2) {
        block_lock.Await(absl::Condition(&release_second_write));
      }
    }

    if (write_id == 1) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                      ERR_MSG("Injected async write failure"));
    }
    TrackingWriteFileSystem::Write(handle, buffer, nr_bytes, location);
  }

  bool WaitForEnteredWrites(idx_t count) {
    absl::MutexLock guard(block_lock);
    auto reached = [&] { return entered_writes >= count; };
    return block_lock.AwaitWithTimeout(absl::Condition(&reached),
                                       absl::Seconds(5));
  }

  void FailFirstWrite() {
    absl::MutexLock guard(block_lock);
    fail_first_write = true;
  }

  void ReleaseSecondWrite() {
    absl::MutexLock guard(block_lock);
    release_second_write = true;
  }

 private:
  absl::Mutex block_lock;
  idx_t entered_writes = 0;
  bool fail_first_write = false;
  bool release_second_write = false;
};

class StringAsyncWriteBuffer : public AsyncWriteBuffer {
 public:
  explicit StringAsyncWriteBuffer(std::string data_p)
    : data(std::move(data_p)) {}

  data_ptr_t Ptr() override { return data_ptr_cast(data.data()); }

  idx_t Size() const override { return data.size(); }

 private:
  std::string data;
};

class BlockingMaterializationState {
 public:
  void Materialize() {
    absl::MutexLock guard(lock);
    entered = true;
    lock.Await(absl::Condition(&released));
    if (fail) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                      ERR_MSG("Injected payload materialization failure"));
    }
  }

  bool WaitForEntered() {
    absl::MutexLock guard(lock);
    return lock.AwaitWithTimeout(absl::Condition(&entered), absl::Seconds(5));
  }

  void Release(bool fail_p) {
    absl::MutexLock guard(lock);
    fail = fail_p;
    released = true;
  }

 private:
  absl::Mutex lock;
  bool entered = false;
  bool released = false;
  bool fail = false;
};

class BlockingMaterializationAsyncWriteBuffer : public AsyncWriteBuffer {
 public:
  BlockingMaterializationAsyncWriteBuffer(
    std::string data_p, std::shared_ptr<BlockingMaterializationState> state_p)
    : data(std::move(data_p)), state(std::move(state_p)) {}

  data_ptr_t Ptr() override {
    state->Materialize();
    return data_ptr_cast(data.data());
  }

  idx_t Size() const override { return data.size(); }

 private:
  std::string data;
  std::shared_ptr<BlockingMaterializationState> state;
};

class TrackingAsyncWriteTarget : public AsyncWriteTarget {
 public:
  void Write(data_ptr_t buffer, idx_t size, idx_t offset) override {
    absl::MutexLock guard(lock);
    writes.emplace_back(const_char_ptr_cast(buffer),
                        UnsafeNumericCast<size_t>(size));
    offsets.push_back(offset);
  }

  absl::Mutex lock;
  std::vector<std::string> writes;
  std::vector<idx_t> offsets;
};

class FailingAsyncWriteTarget : public AsyncWriteTarget {
 public:
  void Write(data_ptr_t buffer, idx_t size, idx_t offset) override {
    (void)buffer;
    (void)size;
    (void)offset;
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                    ERR_MSG("Injected managed queue failure"));
  }
};

class BlockingAsyncWriteTarget : public AsyncWriteTarget {
 public:
  void Write(data_ptr_t buffer, idx_t size, idx_t offset) override {
    (void)buffer;
    absl::MutexLock guard(lock);
    active_writes++;
    max_active_writes = std::max(max_active_writes, active_writes);
    entered_writes++;
    lock.Await(absl::Condition(&release_writes));
    write_sizes.push_back(size);
    offsets.push_back(offset);
    active_writes--;
  }

  bool WaitForEnteredWrites(idx_t count) {
    absl::MutexLock guard(lock);
    auto reached = [&] { return entered_writes >= count; };
    return lock.AwaitWithTimeout(absl::Condition(&reached), absl::Seconds(5));
  }

  void ReleaseWrites() {
    absl::MutexLock guard(lock);
    release_writes = true;
  }

  idx_t MaxActiveWrites() {
    absl::MutexLock guard(lock);
    return max_active_writes;
  }

  absl::Mutex lock;
  std::vector<idx_t> write_sizes;
  std::vector<idx_t> offsets;
  idx_t entered_writes = 0;
  idx_t active_writes = 0;
  idx_t max_active_writes = 0;
  bool release_writes = false;
};

class SequentialAsyncWriteStreamTarget : public ManagedAsyncWriteStreamTarget {
 public:
  SequentialAsyncWriteStreamTarget(BlockingAsyncWriteTarget& target_p,
                                   bool local_file_p)
    : target(target_p), local_file(local_file_p) {}

  FileWriteMode GetWriteMode() override { return FileWriteMode::SEQUENTIAL; }

  bool IsLocalFile() override { return local_file; }

  void Write(data_ptr_t, idx_t, idx_t) override {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Unexpected positional write to sequential test target"));
  }

  void Write(data_ptr_t buffer, idx_t size) override {
    target.Write(buffer, size, offset);
    offset += size;
  }

 private:
  BlockingAsyncWriteTarget& target;
  const bool local_file;
  idx_t offset = 0;
};

class BlockingAsyncTaskState {
 public:
  bool WaitForStarted(idx_t count) {
    absl::MutexLock guard(lock);
    auto reached = [&] { return started_tasks >= count; };
    return lock.AwaitWithTimeout(absl::Condition(&reached), absl::Seconds(5));
  }

  void Release() {
    absl::MutexLock guard(lock);
    released = true;
  }

  void Enter() {
    absl::MutexLock guard(lock);
    started_tasks++;
    lock.Await(absl::Condition(&released));
  }

 private:
  absl::Mutex lock;
  idx_t started_tasks = 0;
  bool released = false;
};

class BlockingAsyncTask : public BaseExecutorTask {
 public:
  BlockingAsyncTask(TaskExecutor& executor, BlockingAsyncTaskState& state_p)
    : BaseExecutorTask(executor), state(state_p) {}

  void ExecuteTask() override { state.Enter(); }

 private:
  BlockingAsyncTaskState& state;
};

class AsyncThreadBlocker {
 public:
  AsyncThreadBlocker(ClientContext& context, idx_t task_count_p,
                     TaskSchedulerType type = TaskSchedulerType::ASYNC)
    : task_count(task_count_p), executor(context, type) {
    for (idx_t task_idx = 0; task_idx < task_count; task_idx++) {
      executor.ScheduleTask(
        std::make_unique<BlockingAsyncTask>(executor, state));
    }
  }

  ~AsyncThreadBlocker() { Release(); }

  bool WaitForStarted() { return state.WaitForStarted(task_count); }

  void Release() {
    if (released) {
      return;
    }
    state.Release();
    try {
      executor.WorkOnTasks();
    } catch (...) {
    }
    released = true;
  }

 private:
  idx_t task_count;
  BlockingAsyncTaskState state;
  TaskExecutor executor;
  bool released = false;
};

static std::string ReadFile(const std::string& path) {
  LocalFileSystem fs;
  auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ);
  auto file_size = NumericCast<idx_t>(handle->GetFileSize());
  std::string result(file_size, '\0');
  handle->Read(data_ptr_cast(result.data()), file_size);
  return result;
}

static std::string CaptureException(const std::function<void()>& action) {
  try {
    action();
  } catch (const std::exception& ex) {
    return ex.what();
  } catch (...) {
    return "unknown exception";
  }
  return std::string();
}

class AsyncFileWriterTest : public TestBase {
 protected:
  ClientContext context;
  const tests::WorkerThreads workers{5};
};

TEST_F(AsyncFileWriterTest, SynchronousQueue) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(0)};
  TrackingAsyncWriteTarget target;
  AsyncWriteQueue queue(context, target);

  absl::Mutex completion_lock;
  std::vector<idx_t> completion_offsets;
  std::vector<idx_t> completion_sizes;
  bool saw_error = false;
  auto completion = [&](idx_t offset, idx_t size,
                        optional_ptr<const irs::pg::SqlErrorData> error) {
    absl::MutexLock guard(completion_lock);
    completion_offsets.push_back(offset);
    completion_sizes.push_back(size);
    saw_error = saw_error || error;
  };

  queue.Submit(AsyncWriteRequest(
    std::make_unique<StringAsyncWriteBuffer>("abc"), 7, completion));
  queue.Close();

  EXPECT_FALSE(queue.IsAsync());
  ASSERT_EQ(target.writes.size(), 1);
  EXPECT_EQ(target.writes[0], "abc");
  EXPECT_EQ(target.offsets[0], 7);
  ASSERT_EQ(completion_offsets.size(), 1);
  EXPECT_EQ(completion_offsets[0], 7);
  EXPECT_EQ(completion_sizes[0], 3);
  EXPECT_FALSE(saw_error);
}

TEST_F(AsyncFileWriterTest, ConcurrentPositionalQueue) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(2)};
  BlockingAsyncWriteTarget target;
  AsyncWriteQueue queue(context, target);

  absl::Mutex completion_lock;
  std::vector<idx_t> completion_offsets;
  std::vector<idx_t> completion_sizes;
  bool saw_error = false;
  auto completion = [&](idx_t offset, idx_t size,
                        optional_ptr<const irs::pg::SqlErrorData> error) {
    absl::MutexLock guard(completion_lock);
    completion_offsets.push_back(offset);
    completion_sizes.push_back(size);
    saw_error = saw_error || error;
  };

  auto write_size = AsyncWriteConfig::TASK_BYTE_BUDGET + 1;
  queue.Submit(
    AsyncWriteRequest(std::make_unique<StringAsyncWriteBuffer>(std::string(
                        UnsafeNumericCast<size_t>(write_size), 'a')),
                      0, completion));
  queue.Submit(
    AsyncWriteRequest(std::make_unique<StringAsyncWriteBuffer>(std::string(
                        UnsafeNumericCast<size_t>(write_size), 'b')),
                      write_size, completion));
  EXPECT_TRUE(target.WaitForEnteredWrites(2));
  EXPECT_GE(target.MaxActiveWrites(), 2);

  target.ReleaseWrites();
  queue.Close();

  ASSERT_EQ(target.write_sizes.size(), 2);
  ASSERT_EQ(completion_offsets.size(), 2);
  ASSERT_EQ(completion_sizes.size(), 2);
  EXPECT_FALSE(saw_error);
  bool saw_first = false;
  bool saw_second = false;
  for (auto offset : completion_offsets) {
    if (offset == 0) {
      saw_first = true;
    }
    if (offset == write_size) {
      saw_second = true;
    }
  }
  EXPECT_TRUE(saw_first);
  EXPECT_TRUE(saw_second);
}

TEST_F(AsyncFileWriterTest, NonContiguousPositionalQueue) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(2)};
  TrackingAsyncWriteTarget target;
  ManagedAsyncWriteQueue queue(context, target);

  ManagedAsyncWriteQueueTest::Submit(
    queue,
    AsyncWriteRequest(std::make_unique<StringAsyncWriteBuffer>("abc"), 32));
  ManagedAsyncWriteQueueTest::Submit(
    queue,
    AsyncWriteRequest(std::make_unique<StringAsyncWriteBuffer>("de"), 0));
  queue.Close();

  ASSERT_EQ(target.writes.size(), 2);
  bool saw_first = false;
  bool saw_second = false;
  for (idx_t write_idx = 0; write_idx < target.writes.size(); write_idx++) {
    if (target.offsets[write_idx] == 32 && target.writes[write_idx] == "abc") {
      saw_first = true;
    }
    if (target.offsets[write_idx] == 0 && target.writes[write_idx] == "de") {
      saw_second = true;
    }
  }
  EXPECT_TRUE(saw_first);
  EXPECT_TRUE(saw_second);
}

TEST_F(AsyncFileWriterTest, AbortAllowsInFlightRefill) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(1)};
  BlockingAsyncWriteTarget target;
  target.ReleaseWrites();
  SequentialAsyncWriteStreamTarget stream_target(target, true);
  ManagedAsyncWriteStreamQueue queue(context, stream_target);
  auto& underlying_queue = ManagedAsyncWriteQueueTest::UnderlyingQueue(queue);
  EXPECT_TRUE(underlying_queue.IsAsync());
  absl::Mutex completion_lock;
  bool completion_entered = false;
  bool release_completion = false;
  std::atomic<bool> completion_released{false};
  std::atomic<bool> refill_finished{false};

  auto completion = [&](idx_t, idx_t,
                        optional_ptr<const irs::pg::SqlErrorData>) {
    {
      absl::MutexLock guard(completion_lock);
      completion_entered = true;
      completion_released = completion_lock.AwaitWithTimeout(
        absl::Condition(&release_completion), absl::Seconds(5));
    }
    if (completion_released) {
      refill_finished = ManagedAsyncWriteQueueTest::TryCompletionRefill(queue);
    }
  };
  ManagedAsyncWriteQueueTest::Submit(
    underlying_queue,
    AsyncWriteRequest(std::make_unique<StringAsyncWriteBuffer>("abc"), 0,
                      completion));
  bool entered_completion;
  {
    absl::MutexLock guard(completion_lock);
    entered_completion = completion_lock.AwaitWithTimeout(
      absl::Condition(&completion_entered), absl::Seconds(5));
  }

  queue.RegisterWrite(std::make_unique<StringAsyncWriteBuffer>("pending"), 0,
                      ManagedAsyncWriteStreamQueue::ScheduleMode::DEFER);
  auto pending_bytes = ManagedAsyncWriteQueueTest::PendingBytes(queue);

  std::string abort_error;
  std::thread abort_thread(
    [&] { abort_error = CaptureException([&] { queue.AbortWrites(); }); });

  auto underlying_closed =
    ManagedAsyncWriteQueueTest::WaitForClosed(underlying_queue);
  {
    absl::MutexLock guard(completion_lock);
    release_completion = true;
  }
  abort_thread.join();

  EXPECT_TRUE(entered_completion);
  EXPECT_TRUE(underlying_closed);
  EXPECT_TRUE(completion_released);
  EXPECT_TRUE(refill_finished);
  EXPECT_EQ(pending_bytes, 7);
  EXPECT_TRUE(abort_error.empty());
  EXPECT_EQ(ManagedAsyncWriteQueueTest::PendingBytes(queue), 0);
  EXPECT_EQ(ManagedAsyncWriteQueueTest::ExternalPendingBytes(underlying_queue),
            0);
  EXPECT_EQ(target.write_sizes, (std::vector<idx_t>{3}));
}

TEST_F(AsyncFileWriterTest, AccountedRequestOwnership) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(1)};
  {
    TrackingAsyncWriteTarget target;
    ManagedAsyncWriteQueue queue(context, target);
    idx_t completion_count = 0;
    bool completion_error = false;
    auto completion = [&](idx_t, idx_t,
                          optional_ptr<const irs::pg::SqlErrorData> error) {
      completion_count++;
      completion_error = completion_error || error;
    };
    AsyncWriteRequest request(std::make_unique<StringAsyncWriteBuffer>("abc"),
                              7, completion);

    ManagedAsyncWriteQueueTest::AddExternalPendingBytes(queue, 3);
    irs::pg::SqlErrorData acceptance_error;
    auto adopted =
      ManagedAsyncWriteQueueTest::TryAdopt(queue, request, acceptance_error);
    EXPECT_TRUE(adopted);
    EXPECT_EQ(acceptance_error.errcode, 0);
    EXPECT_EQ(request.payload, nullptr);
    EXPECT_EQ(ManagedAsyncWriteQueueTest::ExternalPendingBytes(queue), 0);
    EXPECT_EQ(ManagedAsyncWriteQueueTest::PendingBytes(queue), 3);

    queue.SchedulePendingWrites(ManagedAsyncWriteQueue::SchedulePolicy::FORCE);
    queue.Close();
    EXPECT_EQ(target.writes, (std::vector<std::string>{"abc"}));
    EXPECT_EQ(target.offsets, (std::vector<idx_t>{7}));
    EXPECT_EQ(completion_count, 1);
    EXPECT_FALSE(completion_error);
  }

  {
    FailingAsyncWriteTarget target;
    ManagedAsyncWriteQueue queue(context, target);
    ManagedAsyncWriteQueueTest::Submit(
      queue,
      AsyncWriteRequest(std::make_unique<StringAsyncWriteBuffer>("failed"), 0));
    auto wait_error = CaptureException([&] { queue.WaitAll(); });
    EXPECT_NE(wait_error.find("Injected managed queue failure"),
              std::string::npos);

    idx_t completion_count = 0;
    AsyncWriteRequest request(
      std::make_unique<StringAsyncWriteBuffer>("abc"), 7,
      [&](idx_t, idx_t, optional_ptr<const irs::pg::SqlErrorData>) {
        completion_count++;
      });
    ManagedAsyncWriteQueueTest::AddExternalPendingBytes(queue, 3);
    irs::pg::SqlErrorData rejection_error;
    auto adopted =
      ManagedAsyncWriteQueueTest::TryAdopt(queue, request, rejection_error);
    EXPECT_FALSE(adopted);
    EXPECT_NE(rejection_error.errcode, 0);
    EXPECT_NE(request.payload, nullptr);
    EXPECT_EQ(ManagedAsyncWriteQueueTest::ExternalPendingBytes(queue), 3);
    EXPECT_EQ(ManagedAsyncWriteQueueTest::PendingBytes(queue), 0);
    EXPECT_EQ(completion_count, 0);

    ManagedAsyncWriteQueueTest::DiscardExternalPendingBytes(queue, 3);
    auto close_error = CaptureException([&] { queue.Close(); });
    EXPECT_EQ(close_error, wait_error);
  }
}

TEST_F(AsyncFileWriterTest, QueuedDrainCoversNewTinyTail) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(2)};
  AsyncThreadBlocker async_thread_blocker(context, 1,
                                          TaskSchedulerType::REGULAR);
  EXPECT_TRUE(async_thread_blocker.WaitForStarted());

  BlockingWriteFileSystem fs(FileWriteMode::POSITIONAL, false);
  auto path = (test_dir() / "queued_tail.tmp").string();
  fs.TryRemoveFile(path);

  std::string large(AsyncWriteConfig::DRAIN_TASK_BYTE_BUDGET * 2 + 1, 'x');
  std::string tail = "tail";

  AsyncFileWriter writer(context, fs, path);
  writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(large));
  writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(tail));
  auto blocked_before_release = fs.BlockedWrites();
  EXPECT_TRUE(blocked_before_release <= 1);

  async_thread_blocker.Release();
  if (blocked_before_release == 0) {
    EXPECT_TRUE(fs.WaitForBlockedWrites(1));
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  EXPECT_TRUE(fs.BlockedWrites() == 1);

  fs.ReleaseWrites();
  writer.Close();
  ASSERT_EQ(fs.write_sizes.size(), 2);
  ASSERT_EQ(fs.write_offsets.size(), 2);
  bool saw_large = false;
  bool saw_tail = false;
  for (idx_t write_idx = 0; write_idx < fs.write_sizes.size(); write_idx++) {
    if (fs.write_sizes[write_idx] == large.size() &&
        fs.write_offsets[write_idx] == 0) {
      saw_large = true;
    }
    if (fs.write_sizes[write_idx] == tail.size() &&
        fs.write_offsets[write_idx] == large.size()) {
      saw_tail = true;
    }
  }
  EXPECT_TRUE(saw_large);
  EXPECT_TRUE(saw_tail);
  fs.RemoveFile(path);
}

TEST_F(AsyncFileWriterTest, RequiresClientContext) {
  TrackingWriteFileSystem fs;
  auto path = (test_dir() / "async_file_writer_no_context.tmp").string();
  fs.TryRemoveFile(path);

  EXPECT_THROW(AsyncFileWriter(QueryContext(), fs, path), irs::InternalError);
  EXPECT_FALSE(fs.FileExists(path));
}

TEST_F(AsyncFileWriterTest, CopyRowsApplyBackpressure) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(1)};
  context.config.threads = 1;

  AsyncThreadBlocker async_thread_blocker(context, 1);
  EXPECT_TRUE(async_thread_blocker.WaitForStarted());

  BlockingWriteFileSystem fs(FileWriteMode::POSITIONAL, false);
  auto path = (test_dir() / "copy_file_writer_async_backpressure.tmp").string();
  fs.TryRemoveFile(path);

  CopyFileWriter copy_file(context, fs, path, FileCompressionType::UNCOMPRESSED,
                           "\n");
  std::string data(32768, 'x');
  const auto regular_threads = TaskScheduler::QueryThreads(context);
  const auto max_pending_bytes =
    ManagedAsyncMemoryConfig::MAX_PENDING_BYTES_PER_THREAD * regular_threads;
  const auto write_count =
    (max_pending_bytes + 2 * AsyncWriteConfig::DRAIN_TASK_BYTE_BUDGET) /
      data.size() +
    1;

  std::atomic<bool> write_finished{false};
  std::exception_ptr write_error;
  std::thread write_thread([&] {
    try {
      for (idx_t write_idx = 0; write_idx < write_count; write_idx++) {
        irs::TrackedVector<std::unique_ptr<AsyncWritePayload>> payload;
        payload.push_back(std::make_unique<StringAsyncWriteBuffer>(data));
        copy_file.WriteRows(std::move(payload));
      }
    } catch (...) {
      write_error = std::current_exception();
    }
    write_finished = true;
  });

  auto entered_backend = fs.WaitForBlockedWrites(1);
  auto finished_before_release = write_finished.load();
  fs.ReleaseWrites();
  async_thread_blocker.Release();
  write_thread.join();

  EXPECT_TRUE(entered_backend);
  EXPECT_FALSE(finished_before_release);
  if (write_error) {
    std::rethrow_exception(write_error);
  }
  EXPECT_EQ(copy_file.Close(), write_count * (data.size() + 1) - 1);
  fs.RemoveFile(path);
}

TEST_F(AsyncFileWriterTest, BatchDefersScheduling) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(1)};
  TrackingWriteFileSystem fs;
  auto path = (test_dir() / "async_file_writer_batch.tmp").string();
  fs.TryRemoveFile(path);

  AsyncFileWriter writer(context, fs, path);
  {
    auto batch_guard = writer.StartBatch();
    writer.WriteData(std::make_unique<StringAsyncWriteBuffer>("abcd"));
    writer.WriteData(std::make_unique<StringAsyncWriteBuffer>("efgh"));

    writer.ApplyBackpressure();
    EXPECT_TRUE(fs.write_sizes.empty());
    batch_guard.Finish();
  }

  writer.Close();
  EXPECT_EQ(ReadFile(path), "abcdefgh");
  ASSERT_EQ(fs.write_sizes.size(), 1);
  fs.RemoveFile(path);
}

TEST_F(AsyncFileWriterTest, SynchronousWrites) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(0)};
  TrackingWriteFileSystem fs;
  auto path = (test_dir() / "async_file_writer_sync.tmp").string();
  fs.TryRemoveFile(path);

  AsyncFileWriter writer(context, fs, path);
  writer.WriteData(const_data_ptr_cast("ab"), 2);
  writer.WriteData(std::make_unique<StringAsyncWriteBuffer>("cd"));

  EXPECT_TRUE(fs.write_sizes.empty());

  writer.Close();
  EXPECT_EQ(ReadFile(path), "abcd");
  ASSERT_EQ(fs.write_sizes.size(), 1);
  EXPECT_EQ(fs.write_sizes[0], 4);
  fs.RemoveFile(path);
}

TEST_F(AsyncFileWriterTest, OrderAroundLargeCopiedWrites) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(1)};
  TrackingWriteFileSystem fs;
  auto path = (test_dir() / "async_file_writer_small_large_small.tmp").string();
  fs.TryRemoveFile(path);

  AsyncFileWriter writer(context, fs, path);
  {
    auto batch_guard = writer.StartBatch();
    std::string large(8192, 'x');
    writer.WriteData(const_data_ptr_cast("PAR1"), 4);
    writer.WriteData(const_data_ptr_cast(large.data()), large.size());
    writer.WriteData(const_data_ptr_cast("PARE"), 4);
    batch_guard.Finish();
  }
  writer.Close();

  EXPECT_EQ(ReadFile(path), "PAR1" + std::string(8192, 'x') + "PARE");
  fs.RemoveFile(path);
}

TEST_F(AsyncFileWriterTest, CopiesTransientInput) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(0)};
  TrackingWriteFileSystem fs;
  auto path = (test_dir() / "async_file_writer_copy.tmp").string();
  fs.TryRemoveFile(path);

  std::string payload = "abcdef";
  AsyncFileWriter writer(context, fs, path);
  writer.WriteData(const_data_ptr_cast(payload.data()), payload.size());
  payload = "XXXXXX";
  writer.Close();

  EXPECT_EQ(ReadFile(path), "abcdef");
  fs.RemoveFile(path);
}

TEST_F(AsyncFileWriterTest, OverwriteStartsAtRequestedOffset) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(1)};
  TrackingWriteFileSystem fs;
  auto path = (test_dir() / "async_file_writer_truncate_write.tmp").string();
  fs.TryRemoveFile(path);

  AsyncFileWriter writer(context, fs, path);
  writer.WriteData(const_data_ptr_cast("abcdef"), 6);
  writer.Overwrite(const_data_ptr_cast("XYZ"), 3, 3);
  writer.Close();

  EXPECT_EQ(ReadFile(path), "abcXYZ");
  fs.RemoveFile(path);
}

TEST_F(AsyncFileWriterTest, SequentialWriteAfterTruncation) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(1)};
  NonPositionalWriteFileSystem fs;
  auto path =
    (test_dir() / "async_file_writer_non_positional_truncate_write.tmp")
      .string();
  fs.TryRemoveFile(path);

  BufferedFileWriter writer(fs, path, BufferedFileWriter::DEFAULT_OPEN_FLAGS,
                            context);
  writer.WriteData(const_data_ptr_cast("abcdef"), 6);
  writer.Flush();
  writer.Truncate(3);
  writer.WriteData(const_data_ptr_cast("XYZ"), 3);
  writer.Close();

  EXPECT_EQ(ReadFile(path), "abcXYZ");
  EXPECT_FALSE(fs.write_offsets.empty());
  for (auto offset : fs.write_offsets) {
    EXPECT_EQ(offset, std::numeric_limits<idx_t>::max());
  }
  fs.RemoveFile(path);
}

TEST_F(AsyncFileWriterTest, WaitAllPreservesOpenBatch) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(1)};
  TrackingWriteFileSystem fs;
  auto path =
    (test_dir() / "async_file_writer_flush_preserves_batch.tmp").string();
  fs.TryRemoveFile(path);

  AsyncFileWriter writer(context, fs, path);
  {
    auto batch_guard = writer.StartBatch();
    writer.WriteData(std::make_unique<StringAsyncWriteBuffer>("ab"));

    writer.WaitAll();
    ASSERT_EQ(fs.write_sizes.size(), 1);
    EXPECT_EQ(fs.write_sizes[0], 2);
    EXPECT_EQ(fs.write_offsets[0], 0);

    writer.WriteData(std::make_unique<StringAsyncWriteBuffer>("cd"));
    ASSERT_EQ(fs.write_sizes.size(), 1);
    batch_guard.Finish();
  }

  writer.Close();
  EXPECT_EQ(ReadFile(path), "abcd");
  ASSERT_EQ(fs.write_sizes.size(), 2);
  fs.RemoveFile(path);
}

TEST_F(AsyncFileWriterTest, ParallelPositionalWrites) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(2)};
  BlockingWriteFileSystem fs(FileWriteMode::POSITIONAL, false);
  auto path =
    (test_dir() / "async_file_writer_parallel_positional.tmp").string();
  fs.TryRemoveFile(path);

  std::string first(AsyncWriteConfig::DRAIN_TASK_BYTE_BUDGET + 1, 'a');
  std::string second(AsyncWriteConfig::DRAIN_TASK_BYTE_BUDGET + 1, 'b');

  AsyncFileWriter writer(context, fs, path);
  {
    auto batch_guard = writer.StartBatch();
    writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(first));
    writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(second));
    batch_guard.Finish();
  }

  auto saw_two_blocked_writes = fs.WaitForBlockedWrites(2);
  auto max_active_writes = fs.MaxActiveWrites();
  fs.ReleaseWrites();
  writer.Close();

  EXPECT_TRUE(saw_two_blocked_writes);
  EXPECT_GE(max_active_writes, 2);
  EXPECT_EQ(ReadFile(path), first + second);
  ASSERT_EQ(fs.write_sizes.size(), 2);

  bool saw_first_offset = false;
  bool saw_second_offset = false;
  for (auto offset : fs.write_offsets) {
    if (offset == 0) {
      saw_first_offset = true;
    }
    if (offset == first.size()) {
      saw_second_offset = true;
    }
  }
  EXPECT_TRUE(saw_first_offset);
  EXPECT_TRUE(saw_second_offset);
  fs.RemoveFile(path);
}

TEST_F(AsyncFileWriterTest, LocalPositionalWritesAreSerialized) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(2)};
  BlockingWriteFileSystem fs(FileWriteMode::POSITIONAL, true);
  auto path = (test_dir() / "async_file_writer_local_positional.tmp").string();
  fs.TryRemoveFile(path);

  std::string first(AsyncWriteConfig::DRAIN_TASK_BYTE_BUDGET + 1, 'a');
  std::string second(AsyncWriteConfig::DRAIN_TASK_BYTE_BUDGET + 1, 'b');

  AsyncFileWriter writer(context, fs, path);
  {
    auto batch_guard = writer.StartBatch();
    writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(first));
    writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(second));
    batch_guard.Finish();
  }

  EXPECT_TRUE(fs.WaitForBlockedWrites(1));
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  auto blocked_writes = fs.BlockedWrites();
  auto max_active_writes = fs.MaxActiveWrites();

  fs.ReleaseWrites();
  writer.Close();

  EXPECT_EQ(blocked_writes, 1);
  EXPECT_EQ(max_active_writes, 1);
  EXPECT_EQ(ReadFile(path), first + second);
  fs.RemoveFile(path);
}

TEST_F(AsyncFileWriterTest, SequentialWritesAreSerialized) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(2)};
  BlockingWriteFileSystem fs(FileWriteMode::SEQUENTIAL, false);
  auto path =
    (test_dir() / "async_file_writer_parallel_non_positional.tmp").string();
  fs.TryRemoveFile(path);

  std::string first(AsyncWriteConfig::DRAIN_TASK_BYTE_BUDGET + 1, 'a');
  std::string second(AsyncWriteConfig::DRAIN_TASK_BYTE_BUDGET + 1, 'b');

  AsyncFileWriter writer(context, fs, path);
  {
    auto batch_guard = writer.StartBatch();
    writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(first));
    writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(second));
    batch_guard.Finish();
  }

  EXPECT_TRUE(fs.WaitForBlockedWrites(1));
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  auto blocked_writes = fs.BlockedWrites();
  auto max_active_writes = fs.MaxActiveWrites();

  fs.ReleaseWrites();
  writer.Close();

  EXPECT_EQ(blocked_writes, 1);
  EXPECT_EQ(max_active_writes, 1);
  EXPECT_EQ(ReadFile(path), first + second);
  ASSERT_EQ(fs.write_sizes.size(), 2);
  for (auto offset : fs.write_offsets) {
    EXPECT_EQ(offset, std::numeric_limits<idx_t>::max());
  }
  fs.RemoveFile(path);
}

TEST_F(AsyncFileWriterTest, ConcurrentSequentialAdmissionOrder) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(2)};
  ConcurrentSequentialWriteFileSystem fs;
  auto path =
    (test_dir() / "async_file_writer_parallel_concurrent_sequential.tmp")
      .string();
  fs.TryRemoveFile(path);

  std::string first(AsyncWriteConfig::DRAIN_TASK_BYTE_BUDGET + 1, 'a');
  std::string second(AsyncWriteConfig::DRAIN_TASK_BYTE_BUDGET + 1, 'b');

  AsyncFileWriter writer(context, fs, path);
  {
    auto batch_guard = writer.StartBatch();
    writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(first));
    writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(second));
    batch_guard.Finish();
  }

  auto saw_two_backend_writes = fs.WaitForBackendWrites(2);
  auto admitted_offsets = fs.AdmittedOffsets();
  auto max_active_backend_writes = fs.MaxActiveBackendWrites();
  bool completed_later_write_first = false;
  if (saw_two_backend_writes) {
    fs.ReleaseWrite(first.size());
    if (fs.WaitForCompletedWrites(1)) {
      auto completed_offsets = fs.CompletedOffsets();
      completed_later_write_first = completed_offsets[0] == first.size();
    }
  }
  fs.ReleaseAllWrites();
  writer.Close();

  EXPECT_TRUE(saw_two_backend_writes);
  EXPECT_EQ(admitted_offsets, (std::vector<idx_t>{0, first.size()}));
  EXPECT_GE(max_active_backend_writes, 2);
  EXPECT_TRUE(completed_later_write_first);
  EXPECT_EQ(ReadFile(path), first + second);
  fs.RemoveFile(path);
}

TEST_F(AsyncFileWriterTest, ConcurrentSequentialCapacity) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(3)};
  ConcurrentSequentialWriteFileSystem fs;
  auto path =
    (test_dir() / "async_file_writer_concurrent_sequential_worker_capacity.tmp")
      .string();
  fs.TryRemoveFile(path);

  auto write_size = AsyncWriteConfig::DRAIN_TASK_BYTE_BUDGET + 1;
  AsyncFileWriter writer(context, fs, path);
  {
    auto batch_guard = writer.StartBatch();
    for (idx_t write_idx = 0; write_idx < 4; write_idx++) {
      writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(
        std::string(UnsafeNumericCast<size_t>(write_size),
                    UnsafeNumericCast<char>('a' + write_idx))));
    }
    batch_guard.Finish();
  }

  auto saw_three_backend_writes = fs.WaitForBackendWrites(3);
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  auto entered_before_release = fs.EnteredBackendWrites();
  fs.ReleaseAllWrites();
  writer.Close();

  EXPECT_TRUE(saw_three_backend_writes);
  EXPECT_EQ(entered_before_release, 3);
  EXPECT_EQ(fs.EnteredBackendWrites(), 4);
  EXPECT_EQ(fs.MaxActiveBackendWrites(), 3);
  EXPECT_EQ(fs.OpenFile(path, FileFlags::FILE_FLAGS_READ)->GetFileSize(),
            4 * write_size);
  fs.RemoveFile(path);
}

TEST_F(AsyncFileWriterTest, SynchronousConcurrentSequentialOffsets) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(0)};
  ConcurrentSequentialWriteFileSystem fs(false);
  auto path =
    (test_dir() / "async_file_writer_sync_concurrent_sequential.tmp").string();
  fs.TryRemoveFile(path);

  AsyncFileWriter writer(context, fs, path);
  writer.WriteData(const_data_ptr_cast("abcdef"), 6);
  writer.Close();

  EXPECT_EQ(fs.AdmittedOffsets(), (std::vector<idx_t>{0}));
  EXPECT_EQ(fs.write_offsets, (std::vector<idx_t>{0}));
  EXPECT_EQ(ReadFile(path), "abcdef");
  fs.RemoveFile(path);
}

TEST_F(AsyncFileWriterTest, MaterializationFailureStopsPublication) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(1)};
  ConcurrentSequentialWriteFileSystem fs;
  auto path =
    (test_dir() /
     "async_file_writer_concurrent_sequential_materialization_error.tmp")
      .string();
  fs.TryRemoveFile(path);

  auto first_size = AsyncWriteConfig::DRAIN_TASK_BYTE_BUDGET + 1;
  auto second_size = AsyncWriteConfig::REMOTE_COALESCE_THRESHOLD + 1;
  auto materialization = std::make_shared<BlockingMaterializationState>();
  AsyncFileWriter writer(context, fs, path);
  writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(
    std::string(UnsafeNumericCast<size_t>(first_size), 'a')));
  auto first_entered = fs.WaitForBackendWrites(1);
  writer.WriteData(std::make_unique<BlockingMaterializationAsyncWriteBuffer>(
    std::string(UnsafeNumericCast<size_t>(second_size), 'b'), materialization));
  writer.WriteData(std::make_unique<StringAsyncWriteBuffer>("tail"));

  fs.ReleaseAllWrites();
  auto materialization_entered = materialization->WaitForEntered();
  std::atomic<bool> wait_started(false);
  std::atomic<bool> wait_finished(false);
  std::string wait_error;
  std::thread wait_thread([&] {
    wait_started.store(true);
    wait_error = CaptureException([&] { writer.WaitAll(); });
    wait_finished.store(true);
  });
  while (!wait_started.load()) {
    std::this_thread::yield();
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  auto wait_blocked_on_materialization = !wait_finished.load();
  materialization->Release(true);
  wait_thread.join();

  auto write_error = CaptureException([&] {
    writer.WriteData(std::make_unique<StringAsyncWriteBuffer>("later"));
  });
  auto close_error = CaptureException([&] { writer.Close(); });
  auto repeated_close_error = CaptureException([&] { writer.Close(); });

  EXPECT_TRUE(first_entered);
  EXPECT_TRUE(materialization_entered);
  EXPECT_TRUE(wait_blocked_on_materialization);
  EXPECT_NE(wait_error.find("Injected payload materialization failure"),
            std::string::npos);
  EXPECT_EQ(write_error, wait_error);
  EXPECT_EQ(close_error, wait_error);
  EXPECT_EQ(repeated_close_error, wait_error);
  EXPECT_EQ(fs.EnteredBackendWrites(), 1);
  fs.TryRemoveFile(path);
}

TEST_F(AsyncFileWriterTest, FailedTailPreservesAcceptedWrites) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(2)};
  ConcurrentSequentialWriteFileSystem fs;
  auto path =
    (test_dir() / "async_file_writer_concurrent_sequential_accepted_error.tmp")
      .string();
  fs.TryRemoveFile(path);

  auto write_size = AsyncWriteConfig::DRAIN_TASK_BYTE_BUDGET + 1;
  AsyncFileWriter writer(context, fs, path);
  writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(
    std::string(UnsafeNumericCast<size_t>(write_size), 'a')));
  writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(
    std::string(UnsafeNumericCast<size_t>(write_size), 'b')));
  auto accepted_writes_entered = fs.WaitForBackendWrites(2);
  writer.WriteData(std::make_unique<StringAsyncWriteBuffer>("tail"));

  fs.fail_writes = true;
  fs.ReleaseAllWrites();
  auto close_error = CaptureException([&] { writer.Close(); });
  auto repeated_close_error = CaptureException([&] { writer.Close(); });

  EXPECT_TRUE(accepted_writes_entered);
  EXPECT_NE(close_error.find("Injected async write failure"),
            std::string::npos);
  EXPECT_EQ(repeated_close_error, close_error);
  EXPECT_EQ(fs.EnteredBackendWrites(), 2);
  fs.TryRemoveFile(path);
}

TEST_F(AsyncFileWriterTest, RemoteFirstDrainThreshold) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(2)};
  BlockingWriteFileSystem fs(FileWriteMode::POSITIONAL, false);
  auto path =
    (test_dir() / "async_file_writer_remote_coalesce_start.tmp").string();
  fs.TryRemoveFile(path);

  std::string first(AsyncWriteConfig::REMOTE_COALESCE_THRESHOLD / 2, 'a');
  std::string second(AsyncWriteConfig::REMOTE_COALESCE_THRESHOLD / 2, 'b');

  AsyncFileWriter writer(context, fs, path);
  writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(first));
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  EXPECT_EQ(fs.BlockedWrites(), 0);

  writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(second));
  EXPECT_TRUE(fs.WaitForBlockedWrites(1));
  fs.ReleaseWrites();
  writer.Close();

  EXPECT_EQ(ReadFile(path), first + second);
  ASSERT_EQ(fs.write_sizes.size(), 1);
  EXPECT_EQ(fs.write_sizes[0], AsyncWriteConfig::REMOTE_COALESCE_THRESHOLD);
  fs.RemoveFile(path);
}

TEST_F(AsyncFileWriterTest, RemoteNonPositionalCoalescing) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(2)};
  BlockingWriteFileSystem fs(FileWriteMode::SEQUENTIAL, false);
  auto path =
    (test_dir() / "async_file_writer_remote_non_positional_coalesce.tmp")
      .string();
  fs.TryRemoveFile(path);

  std::string first(AsyncWriteConfig::REMOTE_COALESCE_THRESHOLD / 2, 'a');
  std::string second(AsyncWriteConfig::REMOTE_COALESCE_THRESHOLD / 2, 'b');

  AsyncFileWriter writer(context, fs, path);
  writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(first));
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  EXPECT_EQ(fs.BlockedWrites(), 0);

  writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(second));
  EXPECT_TRUE(fs.WaitForBlockedWrites(1));
  fs.ReleaseWrites();
  writer.Close();

  EXPECT_EQ(ReadFile(path), first + second);
  ASSERT_EQ(fs.write_sizes.size(), 1);
  EXPECT_EQ(fs.write_sizes[0], AsyncWriteConfig::REMOTE_COALESCE_THRESHOLD);
  EXPECT_EQ(fs.write_offsets[0], std::numeric_limits<idx_t>::max());
  fs.RemoveFile(path);
}

TEST_F(AsyncFileWriterTest, SmallRemoteTailWaitsForDrain) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(4)};
  BlockingWriteFileSystem fs(FileWriteMode::POSITIONAL, false);
  auto path =
    (test_dir() / "async_file_writer_remote_large_then_tiny.tmp").string();
  fs.TryRemoveFile(path);

  std::string large(AsyncWriteConfig::DRAIN_TASK_BYTE_BUDGET * 2 + 1, 'x');
  std::string tail = "tail";

  AsyncFileWriter writer(context, fs, path);
  {
    auto batch_guard = writer.StartBatch();
    writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(large));
    writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(tail));
    batch_guard.Finish();
  }

  EXPECT_TRUE(fs.WaitForBlockedWrites(1));
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  EXPECT_EQ(fs.BlockedWrites(), 1);

  fs.ReleaseWrites();
  writer.Close();
  EXPECT_EQ(ReadFile(path), large + tail);
  fs.RemoveFile(path);
}

TEST_F(AsyncFileWriterTest, CloseDrainsRemoteTail) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(2)};
  BlockingWriteFileSystem fs(FileWriteMode::SEQUENTIAL, false);
  auto path =
    (test_dir() / "async_file_writer_remote_non_positional_close_tail.tmp")
      .string();
  fs.TryRemoveFile(path);

  std::string large(AsyncWriteConfig::REMOTE_COALESCE_THRESHOLD + 17, 'x');
  std::string tail(1024, 't');

  AsyncFileWriter writer(context, fs, path);
  writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(large));
  EXPECT_TRUE(fs.WaitForBlockedWrites(1));
  writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(tail));

  std::atomic<bool> close_started(false);
  std::exception_ptr close_error;
  std::thread close_thread([&] {
    close_started.store(true);
    try {
      writer.Close();
    } catch (...) {
      close_error = std::current_exception();
    }
  });

  while (!close_started.load()) {
    std::this_thread::yield();
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  auto blocked_writes = fs.BlockedWrites();
  fs.ReleaseWrites();
  close_thread.join();
  if (close_error) {
    std::rethrow_exception(close_error);
  }

  EXPECT_EQ(blocked_writes, 1);
  EXPECT_EQ(ReadFile(path), large + tail);
  for (auto offset : fs.write_offsets) {
    EXPECT_EQ(offset, std::numeric_limits<idx_t>::max());
  }
  fs.RemoveFile(path);
}

TEST_F(AsyncFileWriterTest, CloseDrainsRemoteSequentialTail) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(2)};
  SequentialExplicitOffsetWriteFileSystem fs;
  auto path =
    (test_dir() / "async_file_writer_remote_sequential_close_tail.tmp")
      .string();
  fs.TryRemoveFile(path);

  std::string large(AsyncWriteConfig::REMOTE_COALESCE_THRESHOLD + 17, 'x');
  std::string tail(1024, 't');

  AsyncFileWriter writer(context, fs, path);
  writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(large));
  EXPECT_TRUE(fs.WaitForBlockedWrites(1));
  writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(tail));

  std::atomic<bool> close_started(false);
  std::exception_ptr close_error;
  std::thread close_thread([&] {
    close_started.store(true);
    try {
      writer.Close();
    } catch (...) {
      close_error = std::current_exception();
    }
  });

  while (!close_started.load()) {
    std::this_thread::yield();
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  fs.ReleaseWrites();
  close_thread.join();
  if (close_error) {
    std::rethrow_exception(close_error);
  }

  EXPECT_EQ(ReadFile(path), large + tail);
  fs.RemoveFile(path);
}

TEST_F(AsyncFileWriterTest,
       ExplicitOffsetsDoNotMakeSequentialWritesPositional) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(2)};
  SequentialExplicitOffsetWriteFileSystem fs;
  auto path =
    (test_dir() / "async_file_writer_sequential_explicit_offset.tmp").string();
  fs.TryRemoveFile(path);

  std::string first(AsyncWriteConfig::DRAIN_TASK_BYTE_BUDGET + 1, 'a');
  std::string second(AsyncWriteConfig::DRAIN_TASK_BYTE_BUDGET + 1, 'b');

  AsyncFileWriter writer(context, fs, path);
  {
    auto batch_guard = writer.StartBatch();
    writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(first));
    writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(second));
    batch_guard.Finish();
  }

  auto saw_first_blocked_write = fs.WaitForBlockedWrites(1);
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  auto max_active_writes = fs.MaxActiveWrites();
  fs.ReleaseWrites();
  writer.Close();

  EXPECT_TRUE(saw_first_blocked_write);
  EXPECT_EQ(max_active_writes, 1);
  EXPECT_EQ(ReadFile(path), first + second);
  fs.RemoveFile(path);
}

TEST_F(AsyncFileWriterTest, CloseReportsNonPositionalErrors) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(1)};
  BlockingWriteFileSystem fs(FileWriteMode::SEQUENTIAL, false);
  auto path =
    (test_dir() / "async_file_writer_non_positional_error.tmp").string();
  fs.TryRemoveFile(path);
  fs.fail_writes = true;

  std::string first(AsyncWriteConfig::REMOTE_COALESCE_THRESHOLD + 17, 'x');

  AsyncFileWriter writer(context, fs, path);
  writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(first));
  EXPECT_TRUE(fs.WaitForBlockedWrites(1));
  writer.WriteData(std::make_unique<StringAsyncWriteBuffer>("tail"));

  fs.ReleaseWrites();
  try {
    writer.Close();
    ADD_FAILURE() << "Expected async write failure";
  } catch (const irs::SqlException& ex) {
    std::string error = ex.what();
    SCOPED_TRACE(error);
    EXPECT_NE(error.find("Injected async write failure"), std::string::npos);
  }

  fs.TryRemoveFile(path);
}

#ifdef SDB_FAULT_INJECTION
TEST_F(AsyncFileWriterTest, SequentialFailureStopsStreamBeforeTaskReturns) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(1)};
  BlockingWriteFileSystem fs(FileWriteMode::SEQUENTIAL, false);
  auto path = (test_dir() / "async_file_writer_failed_completion.tmp").string();
  fs.TryRemoveFile(path);
  fs.fail_writes = true;

  std::string first(AsyncWriteConfig::REMOTE_COALESCE_THRESHOLD + 17, 'x');
  std::string next(AsyncWriteConfig::REMOTE_COALESCE_THRESHOLD, 'y');

  FaultPoints::Arm("async_write_failure_completed");
  AsyncFileWriter writer(context, fs, path);
  writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(first));
  EXPECT_TRUE(fs.WaitForBlockedWrites(1));
  writer.WriteData(std::make_unique<StringAsyncWriteBuffer>("tail"));
  fs.ReleaseWrites();
  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!FaultPoints::Armed("async_write_failure_completed:parked") &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  auto parked = FaultPoints::Armed("async_write_failure_completed:parked");

  std::string write_error;
  try {
    writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(next));
  } catch (const irs::SqlException& ex) {
    write_error = ex.what();
  }
  FaultPoints::Clear();
  EXPECT_TRUE(parked);
  SCOPED_TRACE(write_error);
  EXPECT_NE(write_error.find("Injected async write failure"),
            std::string::npos);

  std::string close_error;
  try {
    writer.Close();
  } catch (const irs::SqlException& ex) {
    close_error = ex.what();
  }
  SCOPED_TRACE(close_error);
  EXPECT_NE(close_error.find("Injected async write failure"),
            std::string::npos);
  EXPECT_EQ(fs.BlockedWrites(), 1);

  fs.TryRemoveFile(path);
}
#endif

TEST_F(AsyncFileWriterTest, CloseDrainsOpenBatch) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(1)};
  TrackingWriteFileSystem fs;
  auto path = (test_dir() / "async_file_writer_close_batch.tmp").string();
  fs.TryRemoveFile(path);

  AsyncFileWriter writer(context, fs, path);
  auto batch_guard = writer.StartBatch();
  writer.WriteData(std::make_unique<StringAsyncWriteBuffer>("abcd"));
  writer.Close();
  batch_guard.Finish();

  EXPECT_EQ(ReadFile(path), "abcd");
  fs.RemoveFile(path);
}

TEST_F(AsyncFileWriterTest, CloseReportsAsynchronousErrors) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(1)};
  TrackingWriteFileSystem fs;
  auto path = (test_dir() / "async_file_writer_error.tmp").string();
  fs.TryRemoveFile(path);
  fs.fail_writes = true;

  AsyncFileWriter writer(context, fs, path);
  try {
    auto batch_guard = writer.StartBatch();
    writer.WriteData(std::make_unique<StringAsyncWriteBuffer>("abcd"));
    writer.Close();
    ADD_FAILURE() << "Expected async write failure";
  } catch (const irs::SqlException& ex) {
    std::string error = ex.what();
    EXPECT_NE(error.find("Injected async write failure"), std::string::npos);
  }

  fs.TryRemoveFile(path);
}

TEST_F(AsyncFileWriterTest, CloseDrainsScheduledTasksAfterFailure) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(2)};
  FailingBlockedWriteFileSystem fs;
  auto path =
    (test_dir() / "async_file_writer_error_close_drains.tmp").string();
  fs.TryRemoveFile(path);

  std::string first(AsyncWriteConfig::DRAIN_TASK_BYTE_BUDGET + 1, 'a');
  std::string second(AsyncWriteConfig::DRAIN_TASK_BYTE_BUDGET + 1, 'b');

  AsyncFileWriter writer(context, fs, path);
  {
    auto batch_guard = writer.StartBatch();
    writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(first));
    writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(second));
    batch_guard.Finish();
  }
  EXPECT_TRUE(fs.WaitForEnteredWrites(2));

  writer.WriteData(const_data_ptr_cast("x"), 1);
  fs.FailFirstWrite();
  std::this_thread::sleep_for(std::chrono::milliseconds(50));

  std::atomic<bool> close_started(false);
  std::atomic<bool> close_finished(false);
  std::exception_ptr close_error;
  std::thread close_thread([&] {
    close_started.store(true);
    try {
      writer.Close();
    } catch (...) {
      close_error = std::current_exception();
    }
    close_finished.store(true);
  });

  while (!close_started.load()) {
    std::this_thread::yield();
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  EXPECT_FALSE(close_finished.load());

  fs.ReleaseSecondWrite();
  close_thread.join();
  EXPECT_TRUE(close_finished.load());
  EXPECT_NE(close_error, nullptr);

  fs.TryRemoveFile(path);
}

TEST_F(AsyncFileWriterTest, CloseDiscardsUnscheduledWritesAfterFailure) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(1)};
  FailingBlockedWriteFileSystem fs;
  auto path =
    (test_dir() / "async_file_writer_error_unscheduled_tail.tmp").string();
  fs.TryRemoveFile(path);

  std::string first(AsyncWriteConfig::DRAIN_TASK_BYTE_BUDGET + 1, 'a');

  AsyncFileWriter writer(context, fs, path);
  writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(first));
  EXPECT_TRUE(fs.WaitForEnteredWrites(1));
  writer.WriteData(std::make_unique<StringAsyncWriteBuffer>("tail"));

  fs.FailFirstWrite();
  try {
    writer.Close();
    ADD_FAILURE() << "Expected async write failure";
  } catch (const irs::SqlException& ex) {
    std::string error = ex.what();
    EXPECT_NE(error.find("Injected async write failure"), std::string::npos);
  }

  fs.TryRemoveFile(path);
}

TEST_F(AsyncFileWriterTest, PublicationRequiresSuccessfulExplicitClose) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(0)};
  TrackingWriteFileSystem fs;
  auto path = (test_dir() / "async_file_writer_explicit_close.tmp").string();
  fs.TryRemoveFile(path);

  {
    auto flags = AsyncFileWriter::DEFAULT_OPEN_FLAGS |
                 FileFlags::FILE_FLAGS_EXCLUSIVE_CREATE;
    AsyncFileWriter writer(context, fs, path, flags);
    writer.WriteData(const_data_ptr_cast("published"), 9);
    writer.Close();
  }

  EXPECT_EQ(fs.AbortCount(), 0);
  EXPECT_EQ(ReadFile(path), "published");
  fs.RemoveFile(path);
}

TEST_F(AsyncFileWriterTest, RejectsIncorrectFinalSizes) {
  for (auto async_threads : {0, 2}) {
    for (auto size_difference : {-32768, 32768}) {
      for (auto exclusive_create : {false, true}) {
        SCOPED_TRACE(testing::Message()
                     << async_threads << " " << size_difference << " "
                     << exclusive_create);

        const tests::ScopedSetting async{"async_threads",
                                         Value::BIGINT(async_threads)};
        SizeMismatchWriteFileSystem fs(size_difference);
        auto path =
          (test_dir() / "async_file_writer_size_mismatch.tmp").string();
        fs.TryRemoveFile(path);

        auto flags = AsyncFileWriter::DEFAULT_OPEN_FLAGS;
        if (exclusive_create) {
          flags |= FileFlags::FILE_FLAGS_EXCLUSIVE_CREATE;
        }
        AsyncFileWriter writer(context, fs, path, flags);
        writer.WriteData(
          std::make_unique<StringAsyncWriteBuffer>(std::string(65536, 'x')));
        auto error = CaptureException([&] { writer.Close(); });
        EXPECT_NE(error.find("File size mismatch"), std::string::npos);
        EXPECT_NE(error.find("expected 65536 bytes"), std::string::npos);
        EXPECT_NE(
          error.find("found " + std::to_string(65536 + size_difference) +
                     " bytes"),
          std::string::npos);
        EXPECT_EQ(CaptureException([&] { writer.Close(); }), error);
        EXPECT_EQ(fs.AbortCount(), 1);
        EXPECT_EQ(fs.FileExists(path), !exclusive_create);
        fs.TryRemoveFile(path);
      }
    }
  }
}

TEST_F(AsyncFileWriterTest, ExclusiveCreationPreservesExistingFiles) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(0)};
  TrackingWriteFileSystem fs;
  auto path =
    (test_dir() / "async_file_writer_exclusive_existing.tmp").string();
  fs.TryRemoveFile(path);
  {
    auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_WRITE |
                                      FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
    std::string contents = "existing";
    handle->Write(data_ptr_cast(contents.data()), contents.size());
    handle->Close();
  }

  auto flags = AsyncFileWriter::DEFAULT_OPEN_FLAGS |
               FileFlags::FILE_FLAGS_EXCLUSIVE_CREATE;
  EXPECT_THROW(AsyncFileWriter(context, fs, path, flags), irs::DuplicateFile);
  EXPECT_EQ(ReadFile(path), "existing");
  fs.RemoveFile(path);
}

TEST_F(AsyncFileWriterTest, DestructionRemovesOnlyExclusiveFiles) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(0)};
  TrackingWriteFileSystem fs;
  auto existing_path =
    (test_dir() / "async_file_writer_preserved_abort.tmp").string();
  auto exclusive_path =
    (test_dir() / "async_file_writer_exclusive_abort.tmp").string();
  fs.TryRemoveFile(existing_path);
  fs.TryRemoveFile(exclusive_path);
  {
    auto handle =
      fs.OpenFile(existing_path, FileFlags::FILE_FLAGS_WRITE |
                                   FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
    handle->Close();
  }

  {
    AsyncFileWriter writer(context, fs, existing_path);
    writer.WriteData(const_data_ptr_cast("pending"), 7);
  }
  EXPECT_TRUE(fs.FileExists(existing_path));

  {
    auto flags = AsyncFileWriter::DEFAULT_OPEN_FLAGS |
                 FileFlags::FILE_FLAGS_EXCLUSIVE_CREATE;
    AsyncFileWriter writer(context, fs, exclusive_path, flags);
    writer.WriteData(const_data_ptr_cast("pending"), 7);
  }
  EXPECT_FALSE(fs.FileExists(exclusive_path));
  EXPECT_EQ(fs.AbortCount(), 2);
  fs.RemoveFile(existing_path);
}

TEST_F(AsyncFileWriterTest, AmbiguousPublication) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(0)};
  PublishingWriteFileSystem fs;
  fs.fail_close_after_publish = true;

  {
    AsyncFileWriter writer(context, fs, "ambiguous-publication");
    writer.WriteData(const_data_ptr_cast("published"), 9);
    auto error = CaptureException([&] { writer.Close(); });
    EXPECT_NE(error.find("Injected ambiguous publish failure"),
              std::string::npos);
  }

  EXPECT_EQ(fs.written_bytes, 9);
  EXPECT_EQ(fs.publish_count, 1);
  EXPECT_EQ(fs.abort_count, 0);
}

TEST_F(AsyncFileWriterTest, FirstWriteErrorSurvivesAbortFailure) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(0)};
  TrackingWriteFileSystem fs;
  fs.fail_writes = true;
  fs.fail_abort = true;
  auto path = (test_dir() / "async_file_writer_primary_error.tmp").string();
  fs.TryRemoveFile(path);
  auto flags = AsyncFileWriter::DEFAULT_OPEN_FLAGS |
               FileFlags::FILE_FLAGS_EXCLUSIVE_CREATE;
  AsyncFileWriter writer(context, fs, path, flags);
  auto payload = std::string(2 * AsyncWriteConfig::COPIED_BUFFER_CAPACITY, 'x');

  auto write_error = CaptureException([&] {
    writer.WriteData(
      std::make_unique<StringAsyncWriteBuffer>(std::move(payload)));
  });
  auto close_error = CaptureException([&] { writer.Close(); });
  EXPECT_NE(write_error.find("Injected async write failure"),
            std::string::npos);
  EXPECT_NE(close_error.find("Injected async write failure"),
            std::string::npos);
  EXPECT_EQ(close_error.find("Injected abort failure"), std::string::npos);
  EXPECT_EQ(fs.AbortCount(), 1);
  EXPECT_FALSE(fs.FileExists(path));
}

TEST_F(AsyncFileWriterTest, ConstructorFailureAbortsAcquiredHandle) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(0)};
  TrackingWriteFileSystem fs;
  fs.fail_get_write_mode = true;
  fs.fail_abort = true;
  auto path = (test_dir() / "async_file_writer_constructor_abort.tmp").string();
  fs.TryRemoveFile(path);
  auto flags = AsyncFileWriter::DEFAULT_OPEN_FLAGS |
               FileFlags::FILE_FLAGS_EXCLUSIVE_CREATE;

  auto error =
    CaptureException([&] { AsyncFileWriter writer(context, fs, path, flags); });
  EXPECT_NE(error.find("Injected write mode failure"), std::string::npos);
  EXPECT_EQ(error.find("Injected abort failure"), std::string::npos);
  EXPECT_EQ(fs.AbortCount(), 1);
  EXPECT_FALSE(fs.FileExists(path));
}

TEST_F(AsyncFileWriterTest, PartialWritesTrackCompletedBytes) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(0)};
  PartialSequentialWriteFileSystem fs;
  auto path =
    (test_dir() / "async_file_writer_partial_sequential.tmp").string();
  fs.TryRemoveFile(path);
  auto initial_bytes_written = context.counters.bytes_written.load();

  AsyncFileWriter writer(context, fs, path);
  writer.WriteData(const_data_ptr_cast("abcdef"), 6);
  writer.Close();

  EXPECT_EQ(fs.write_sizes, (std::vector<idx_t>{2, 2, 2}));
  EXPECT_EQ(context.counters.bytes_written.load() - initial_bytes_written, 6);
  EXPECT_EQ(ReadFile(path), "abcdef");
  fs.RemoveFile(path);
}

TEST_F(AsyncFileWriterTest, NegativeWriteDoesNotCountBytes) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(0)};
  PartialSequentialWriteFileSystem fs;
  fs.return_negative = true;
  auto path =
    (test_dir() / "async_file_writer_negative_sequential.tmp").string();
  fs.TryRemoveFile(path);
  auto initial_bytes_written = context.counters.bytes_written.load();

  {
    AsyncFileWriter writer(context, fs, path);
    writer.WriteData(const_data_ptr_cast("abcdef"), 6);
    auto error = CaptureException([&] { writer.Close(); });
    EXPECT_NE(error.find("Failed to write to file"), std::string::npos);
    EXPECT_EQ(context.counters.bytes_written.load(), initial_bytes_written);
  }
  fs.TryRemoveFile(path);
}

TEST_F(AsyncFileWriterTest, CompressedInitializationFailureAbortsChild) {
  TrackingWriteFileSystem child_fs;
  FailingInitializeCompressedFileSystem compressed_fs;
  auto path = (test_dir() / "compressed_file_initialize_abort.tmp").string();
  child_fs.TryRemoveFile(path);

  {
    auto child =
      child_fs.OpenFile(path, FileFlags::FILE_FLAGS_WRITE |
                                FileFlags::FILE_FLAGS_FILE_CREATE_NEW |
                                FileFlags::FILE_FLAGS_EXCLUSIVE_CREATE);
    auto file =
      std::make_unique<CompressedFile>(compressed_fs, std::move(child), path);
    EXPECT_THROW(file->Initialize(QueryContext(), true), irs::IoError);
  }

  EXPECT_EQ(child_fs.AbortCount(), 1);
  EXPECT_FALSE(child_fs.FileExists(path));
}

TEST_F(AsyncFileWriterTest, CompressedAbortRemovesExclusiveOutput) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(0)};
  auto& fs = irs::Runtime::Get().Files();
  auto path = (test_dir() / "async_file_writer_compressed_abort.gz").string();
  fs.TryRemoveFile(path);

  {
    auto flags = AsyncFileWriter::DEFAULT_OPEN_FLAGS |
                 FileFlags::FILE_FLAGS_EXCLUSIVE_CREATE |
                 FileCompressionType::GZIP;
    AsyncFileWriter writer(context, fs, path, flags);
    writer.WriteData(const_data_ptr_cast("pending"), 7);
  }

  EXPECT_FALSE(fs.FileExists(path));
}

TEST_F(AsyncFileWriterTest, AbortDrainsActiveWrite) {
  const tests::ScopedSetting async{"async_threads", Value::BIGINT(1)};
  BlockingWriteFileSystem fs(FileWriteMode::POSITIONAL, false);
  auto path = (test_dir() / "async_file_writer_running_abort.tmp").string();
  fs.TryRemoveFile(path);
  AsyncFileWriter writer(context, fs, path);
  writer.WriteData(std::make_unique<StringAsyncWriteBuffer>(
    std::string(AsyncWriteConfig::DRAIN_TASK_BYTE_BUDGET, 'a')));
  EXPECT_TRUE(fs.WaitForBlockedWrites(1));

  std::atomic<bool> abort_finished{false};
  std::exception_ptr abort_error;
  std::thread abort_thread([&] {
    try {
      writer.AbortWrite();
    } catch (...) {
      abort_error = std::current_exception();
    }
    abort_finished = true;
  });
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  EXPECT_FALSE(abort_finished.load());

  fs.ReleaseWrites();
  abort_thread.join();
  EXPECT_EQ(abort_error, nullptr);
  EXPECT_TRUE(abort_finished.load());
  EXPECT_EQ(fs.AbortCount(), 1);
  ASSERT_EQ(fs.write_sizes.size(), 1);
  fs.RemoveFile(path);
}

}  // namespace
}  // namespace duckdb
