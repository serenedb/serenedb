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

#include "iresearch/io/files/async_write_queue.hpp"

#include <absl/cleanup/cleanup.h>

#include <algorithm>
#include <cstring>
#include <mutex>
#include <tuple>
#include <utility>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace duckdb {

AsyncWriteQueue::AsyncWriteQueue(ClientContext& context_p, FileHandle& file_p,
                                 bool local)
  : context(context_p),
    file(file_p),
    write_bytes(local ? LOCAL_WRITE_BYTES : REMOTE_WRITE_BYTES),
    max_merged_bytes(local ? LOCAL_WRITE_BYTES : MAX_MERGED_BYTES),
    first_request_bytes(local ? 1 : REMOTE_WRITE_BYTES),
    governor(context),
    sequential(file.GetWriteMode() == FileWriteMode::SEQUENTIAL),
    max_writers(
      local || sequential
        ? 1
        : std::max<idx_t>(TaskScheduler::QueryAsyncThreads(context), 1)),
    executor(context, TaskSchedulerType::ASYNC) {}

AsyncWriteQueue::~AsyncWriteQueue() { Fail(); }

void AsyncWriteQueue::Push(std::unique_ptr<AsyncWritePayload> payload) {
  const auto size = payload->Size();
  if (size == 0) {
    return;
  }
  {
    const absl::MutexLock guard(lock);
    if (!failed) {
      pending.emplace_back(std::move(payload), size);
      pending_bytes += size;
      unwritten_bytes += size;
      return;
    }
  }
  executor.WorkOnTasks();
}

void AsyncWriteQueue::ApplyBackpressure() {
  idx_t unwritten;
  {
    const absl::MutexLock guard(lock);
    unwritten = unwritten_bytes;
  }
  governor.UpdateReservation(unwritten);
  Flush(governor.BackpressureBudget());
}

void AsyncWriteQueue::Flush(idx_t limit) {
  while (true) {
    idx_t seen;
    {
      const absl::MutexLock guard(lock);
      if (failed) {
        break;
      }
      flushing = unwritten_bytes > limit;
      StartWriters();
      if (!flushing) {
        return;
      }
      seen = started_writers;
    }
    std::shared_ptr<Task> task;
    if (executor.GetTask(task)) {
      std::ignore = task->Execute(TaskExecutionMode::PROCESS_ALL);
      continue;
    }
    const TaskScheduler::BlockingScope blocking;
    const absl::MutexLock guard(lock);
    const auto progressed = [&]() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
      return failed || unwritten_bytes <= limit || started_writers != seen;
    };
    lock.Await(absl::Condition(&progressed));
  }
  executor.WorkOnTasks();
}

void AsyncWriteQueue::StartWriters() {
  while (writers != max_writers && HasRequest(writers)) {
    ++writers;
    ++idle_writers;
    ++started_writers;
    executor.ScheduleTask([this] { RunWriter(); }, "AsyncWriteTask");
  }
}

void AsyncWriteQueue::RunWriter() {
  std::unique_lock<absl::Mutex> in_order(order, std::defer_lock);
  absl::Cleanup fail = [&] {
    SDB_IF_FAILURE("async_write_fails_during_handover") {
      const absl::MutexLock guard(lock);
      const auto followed = [&]() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
        return failed || writers - idle_writers > 1;
      };
      lock.Await(absl::Condition(&followed));
    }
    Fail();
  };
  idx_t written = 0;
  while (const auto size = WriteRequest(in_order)) {
    const absl::MutexLock guard(lock);
    unwritten_bytes -= size;
    written += size;
    if (written >= TURN_BYTES) {
      --writers;
      StartWriters();
      break;
    }
    ++idle_writers;
  }
  std::move(fail).Cancel();
}

idx_t AsyncWriteQueue::WriteRequest(std::unique_lock<absl::Mutex>& in_order) {
  in_order.lock();
  auto request = TakeRequest();
  if (request.size == 0) {
    return 0;
  }
  AllocatedData merged;
  if (request.payloads.size() > 1) {
    merged = Merge(request);
  }
  const auto data =
    merged.IsSet() ? merged.get() : request.payloads.front()->Ptr();
  SDB_IF_FAILURE("async_write_fails_during_handover") {
    const absl::MutexLock guard(lock);
    const auto alone = [&]() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
      return failed || writers - idle_writers == 1;
    };
    lock.Await(absl::Condition(&alone));
  }
  in_order.unlock();
  if (sequential) {
    file.Write(context, data, request.size);
  } else {
    file.Write(context, data, request.size, request.offset);
  }
  return request.size;
}

bool AsyncWriteQueue::HasRequest(idx_t other_writers) const {
  const auto claimed = idle_writers * max_merged_bytes;
  if (pending_bytes <= claimed) {
    return false;
  }
  return flushing ||
         pending_bytes - claimed >=
           (other_writers == 0 ? first_request_bytes : MAX_MERGED_BYTES);
}

AsyncWriteQueue::Request AsyncWriteQueue::TakeRequest() {
  Request request;
  const absl::MutexLock guard(lock);
  --idle_writers;
  if (!HasRequest(writers - 1)) {
    --writers;
    return request;
  }
  size_t small_writes = 0;
  idx_t small_bytes = 0;
  while (small_writes != pending.size() &&
         pending[small_writes].size < write_bytes &&
         small_bytes + pending[small_writes].size <= max_merged_bytes) {
    small_bytes += pending[small_writes++].size;
  }
  size_t count = 0;
  do {
    request.size += pending[count++].size;
  } while (count < small_writes && (request.size < write_bytes ||
                                    small_bytes - request.size < write_bytes));
  request.payloads.reserve(count);
  for (; count != 0; --count) {
    request.payloads.push_back(std::move(pending.front().payload));
    pending.pop_front();
  }
  request.offset = next_offset;
  next_offset += request.size;
  pending_bytes -= request.size;
  return request;
}

AllocatedData AsyncWriteQueue::Merge(Request& request) {
  auto merged = BufferAllocator::Get(context).Allocate(request.size);
  auto* out = merged.get();
  for (auto& payload : request.payloads) {
    const auto size = payload->Size();
    std::memcpy(out, payload->Ptr(), size);
    out += size;
    payload.reset();
  }
  return merged;
}

void AsyncWriteQueue::Fail() noexcept {
  irs::TrackedDeque<Pending> dropped;
  const absl::MutexLock guard(lock);
  failed = true;
  pending_bytes = 0;
  pending.swap(dropped);
}

}  // namespace duckdb
