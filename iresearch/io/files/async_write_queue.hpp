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
#include <absl/container/inlined_vector.h>
#include <absl/synchronization/mutex.h>

#include <memory>
#include <mutex>
#include <utility>

#include "iresearch/io/files/async_memory_governor.hpp"
#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace duckdb {

class ClientContext;
struct FileHandle;

class AsyncWritePayload {
 public:
  virtual ~AsyncWritePayload() = default;

  virtual data_ptr_t Ptr() = 0;
  virtual idx_t Size() const = 0;
};

using AsyncWriteBuffer = AsyncWritePayload;

class StringPayload final : public AsyncWritePayload {
 public:
  explicit StringPayload(irs::TrackedString bytes_p)
    : bytes(std::move(bytes_p)) {}

  data_ptr_t Ptr() final { return data_ptr_cast(bytes.data()); }
  idx_t Size() const final { return bytes.size(); }

 private:
  irs::TrackedString bytes;
};

template<typename OWNER>
class HeldPayload final : public AsyncWritePayload {
 public:
  HeldPayload(OWNER owner_p, data_ptr_t data_p, idx_t size_p)
    : owner(std::move(owner_p)), data(data_p), size(size_p) {}

  data_ptr_t Ptr() final { return data; }
  idx_t Size() const final { return size; }

 private:
  OWNER owner;
  data_ptr_t data;
  idx_t size;
};

class AsyncWriteQueue {
 public:
  static constexpr idx_t LOCAL_WRITE_BYTES = idx_t(4) << 10;
  static constexpr idx_t REMOTE_WRITE_BYTES = idx_t(8) << 20;
  static constexpr idx_t MAX_MERGED_BYTES = idx_t(16) << 20;
  static constexpr idx_t TURN_BYTES = idx_t(4) << 20;

  AsyncWriteQueue(ClientContext& context, FileHandle& file, bool local);
  ~AsyncWriteQueue();
  AsyncWriteQueue(const AsyncWriteQueue&) = delete;
  AsyncWriteQueue& operator=(const AsyncWriteQueue&) = delete;

  void Push(std::unique_ptr<AsyncWritePayload> payload);
  void ApplyBackpressure();
  void WaitAll() { Flush(0); }

 private:
  struct Pending {
    std::unique_ptr<AsyncWritePayload> payload;
    idx_t size;
  };

  struct Request {
    absl::InlinedVector<
      std::unique_ptr<AsyncWritePayload>, 1,
      irs::TrackedAllocator<std::unique_ptr<AsyncWritePayload>>>
      payloads;
    idx_t offset = 0;
    idx_t size = 0;
  };

  void Flush(idx_t limit);
  void StartWriters() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void RunWriter();
  idx_t WriteRequest(std::unique_lock<absl::Mutex>& in_order);
  bool HasRequest(idx_t other_writers) const
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  Request TakeRequest();
  AllocatedData Merge(Request& request);
  void Fail() noexcept;

  ClientContext& context;
  FileHandle& file;
  const idx_t write_bytes;
  const idx_t max_merged_bytes;
  const idx_t first_request_bytes;
  ManagedAsyncMemoryGovernor governor;

  absl::Mutex order ABSL_ACQUIRED_BEFORE(lock);
  absl::Mutex lock;
  irs::TrackedDeque<Pending> pending ABSL_GUARDED_BY(lock);
  idx_t pending_bytes ABSL_GUARDED_BY(lock) = 0;
  idx_t unwritten_bytes ABSL_GUARDED_BY(lock) = 0;
  idx_t next_offset ABSL_GUARDED_BY(lock) = 0;
  idx_t writers ABSL_GUARDED_BY(lock) = 0;
  idx_t idle_writers ABSL_GUARDED_BY(lock) = 0;
  idx_t started_writers ABSL_GUARDED_BY(lock) = 0;
  bool flushing ABSL_GUARDED_BY(lock) = false;
  bool failed ABSL_GUARDED_BY(lock) = false;
  const bool sequential;
  const idx_t max_writers;

  TaskExecutor executor;
};

}  // namespace duckdb
