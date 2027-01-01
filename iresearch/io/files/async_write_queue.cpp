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

namespace duckdb {
namespace {

void FailRequests(std::deque<AsyncWriteRequest>& requests,
                  const irs::pg::SqlErrorData& error) noexcept {
  for (auto& request : requests) {
    try {
      request.Complete(error);
    } catch (...) {
    }
  }
}

}  // namespace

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

<<<<<<< HEAD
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
=======
AsyncWriteQueue::~AsyncWriteQueue() {
  absl::MutexLock guard(lock);
  D_ASSERT(Drained());
}

bool AsyncWriteQueue::HasError() { return executor && executor->HasError(); }

void AsyncWriteQueue::Submit(AsyncWriteRequest request) {
  if (!request.payload || request.Size() == 0) {
    return;
  }
  if (executor && executor->HasError()) {
    auto error = executor->GetError();
    request.Complete(error);
    irs::ThrowSqlError(std::move(error));
  }
  if (!executor) {
    VerifyOpen();
    WriteRequest(request);
    return;
  }

  try {
    const auto request_size = request.Size();
    absl::MutexLock guard(lock);
    VerifyOpen();
    pending_requests.push_back(std::move(request));
    pending_bytes += request_size;
  } catch (...) {
    auto error_ptr = std::current_exception();
    const auto error = irs::pg::ToSqlError(error_ptr);
    request.Complete(error);
    std::rethrow_exception(error_ptr);
  }
  ScheduleTasksInternal();
}

idx_t AsyncWriteQueue::SelectPendingRequestBytes(idx_t skip_bytes) const {
  D_ASSERT(skip_bytes <= pending_bytes);
  idx_t skipped_bytes = 0;
  idx_t selected_bytes = 0;
  auto byte_budget = TaskByteBudget();
  D_ASSERT(byte_budget > 0);

  for (auto& request : pending_requests) {
    auto request_size = request.Size();
    if (skipped_bytes < skip_bytes) {
      skipped_bytes += request_size;
>>>>>>> origin/main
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

<<<<<<< HEAD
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
=======
idx_t AsyncWriteQueue::TakeRequests(std::deque<AsyncWriteRequest>& requests) {
  absl::MutexLock guard(lock);
  D_ASSERT(active_tasks > 0);
  D_ASSERT(pending_tasks > 0);
  D_ASSERT(!pending_task_bytes.empty());
  pending_tasks--;
  auto selected_bytes = pending_task_bytes.front();
  pending_task_bytes.pop_front();
  D_ASSERT(scheduled_pending_bytes >= selected_bytes);
  scheduled_pending_bytes -= selected_bytes;
  if (pending_requests.empty()) {
>>>>>>> origin/main
    return 0;
  }
  AllocatedData merged;
  if (request.payloads.size() > 1) {
    merged = Merge(request);
  }
<<<<<<< HEAD
  const auto data =
    merged.IsSet() ? merged.get() : request.payloads.front()->Ptr();
=======
  D_ASSERT(request_bytes == selected_bytes);
  D_ASSERT(pending_bytes >= request_bytes);
  pending_bytes -= request_bytes;
  in_flight_bytes += request_bytes;
  return request_bytes;
}

void AsyncWriteQueue::FinishTask(idx_t task_size) {
  absl::MutexLock guard(lock);
  D_ASSERT(active_tasks > 0);
  active_tasks--;
  D_ASSERT(in_flight_bytes >= task_size);
  in_flight_bytes -= task_size;
}

void AsyncWriteQueue::CancelScheduledTasks(idx_t task_count) {
  if (task_count == 0) {
    return;
  }
  absl::MutexLock guard(lock);
  D_ASSERT(active_tasks >= task_count);
  D_ASSERT(pending_tasks >= task_count);
  active_tasks -= task_count;
  pending_tasks -= task_count;
  for (idx_t task_idx = 0; task_idx < task_count; task_idx++) {
    D_ASSERT(!pending_task_bytes.empty());
    auto task_bytes = pending_task_bytes.back();
    pending_task_bytes.pop_back();
    D_ASSERT(scheduled_pending_bytes >= task_bytes);
    scheduled_pending_bytes -= task_bytes;
  }
}

void AsyncWriteQueue::DrainRequests() {
  std::deque<AsyncWriteRequest> requests;
  idx_t task_size = 0;
  absl::Cleanup finish = [&] { FinishTask(task_size); };
  task_size = TakeRequests(requests);
  if (requests.empty()) {
    return;
  }
  try {
    for (; !requests.empty(); requests.pop_front()) {
      WriteRequest(requests.front());
    }
  } catch (...) {
    auto error_ptr = std::current_exception();
    const auto error = irs::pg::ToSqlError(error_ptr);
    requests.pop_front();
    FailRequests(requests, error);
    std::rethrow_exception(error_ptr);
  }
  std::move(finish).Invoke();
  ScheduleTasksInternal();
}

void AsyncWriteQueue::WriteRequest(AsyncWriteRequest& request) {
  std::exception_ptr failure;
  try {
    WriteBuffer(request.payload->Ptr(), request.Size(), request.offset);
  } catch (...) {
    failure = std::current_exception();
  }

  if (failure) {
    const auto error = irs::pg::ToSqlError(failure);
    request.Complete(error);
    SDB_PARK_ONCE_ON_FAILURE("async_write_failure_completed");
    std::rethrow_exception(failure);
  }
  request.Complete(nullptr);
}

void AsyncWriteQueue::WriteBuffer(data_ptr_t buffer, idx_t size, idx_t offset) {
  if (size == 0) {
    return;
  }
  target.Write(buffer, size, offset);
}

void AsyncWriteQueue::RethrowTaskError() {
  if (executor && executor->HasError()) {
    executor->ThrowError();
  }
}

void AsyncWriteQueue::WorkOnPendingTask() {
  if (!executor) {
    VerifyOpen();
    return;
  }
  std::shared_ptr<Task> task;
  if (!executor->GetTask(task)) {
    executor->WaitForProgress();
    return;
  }
#ifdef DEBUG
  auto result = task->Execute(TaskExecutionMode::PROCESS_ALL);
  D_ASSERT(result != TaskExecutionResult::TASK_BLOCKED);
#else
  task->Execute(TaskExecutionMode::PROCESS_ALL);
#endif
  task.reset();
}

void AsyncWriteQueue::Flush() {
  if (executor && !Closed()) {
    // join before leaving this scope, whether the scheduling succeeds or throws
    TaskExecutor::JoinGuard join(*executor);
    ScheduleTasksInternal(true);
  }
  RethrowTaskError();
}

void AsyncWriteQueue::VerifyDrained() const {
  if (!Drained()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("AsyncWriteQueue still owns submitted writes"));
  }
}

void AsyncWriteQueue::CancelPendingRequestsAfterFailure(
  const irs::pg::SqlErrorData& error) noexcept {
  std::deque<AsyncWriteRequest> requests;
  {
    absl::MutexLock guard(lock);
    D_ASSERT(Idle());
    if (!Idle()) {
      return;
    }

    requests = std::move(pending_requests);
    pending_bytes = 0;
    closed = true;
  }

  FailRequests(requests, error);
}

void AsyncWriteQueue::Close() {
  if (Closed()) {
    RethrowTaskError();
    return;
  }

  try {
    Flush();
  } catch (...) {
    auto error = std::current_exception();
    auto error_data = irs::pg::ToSqlError(error);
    CancelPendingRequestsAfterFailure(error_data);
    std::rethrow_exception(error);
  }

  absl::MutexLock guard(lock);
  VerifyDrained();
  closed = true;
}

void AsyncWriteQueue::AbortWrites() {
  {
    absl::MutexLock guard(lock);
    if (closed) {
      return;
    }
    closed = true;
  }

  if (executor) {
    executor->CancelAndDrain();
  }
  const auto abort_error = SQL_ERROR_DATA(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                                          ERR_MSG("Async writes aborted"));
  CancelPendingRequestsAfterFailure(abort_error);
  RethrowTaskError();
}

bool AsyncWriteQueue::Closed() {
  absl::MutexLock guard(lock);
  return closed;
}

void AsyncWriteQueue::VerifyOpen() const {
  if (closed) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Cannot use closed AsyncWriteQueue"));
  }
}

ManagedAsyncWriteQueue::ManagedAsyncWriteQueue(ClientContext& client_context_p,
                                               AsyncWriteTarget& target_p,
                                               bool async, bool concurrent)
  : client_context(client_context_p),
    target(target_p),
    memory_governor(client_context_p) {
  AsyncWriteTarget& async_target = *this;
  write_queue = std::make_unique<AsyncWriteQueue>(client_context, async_target,
                                                  async, concurrent);
}

ManagedAsyncWriteQueue::~ManagedAsyncWriteQueue() {
  absl::MutexLock guard(lock);
  D_ASSERT(Drained());
}

ManagedAsyncWriteQueue::AccountedWriteAdoption
ManagedAsyncWriteQueue::TryAdoptAccountedWrite(AsyncWriteRequest& request,
                                               irs::pg::SqlErrorData& error) {
  try {
    if (!write_queue->IsAsync()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Accounted async writes require an asynchronous write queue"));
    }
    RethrowTaskError();

    auto request_size = request.Size();
    absl::MutexLock guard(lock);
    VerifyOpen();
    if (external_pending_bytes < request_size) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Accounted async write exceeds externally tracked bytes"));
    }
    pending_writes.push_back(std::move(request));
    external_pending_bytes -= request_size;
    pending_bytes += request_size;
    return AccountedWriteAdoption::ACCEPTED;
  } catch (...) {
    error = irs::pg::ToSqlError(std::current_exception());
  }
  return AccountedWriteAdoption::REJECTED;
}

void ManagedAsyncWriteQueue::AddExternalPendingBytes(idx_t bytes,
                                                     bool update_memory) {
  if (bytes == 0 || !write_queue->IsAsync()) {
    return;
  }
  {
    absl::MutexLock guard(lock);
    VerifyOpen();
    external_pending_bytes += bytes;
  }
  if (update_memory) {
    UpdateMemoryState();
  }
}

void ManagedAsyncWriteQueue::DiscardExternalPendingBytes(idx_t bytes) noexcept {
  if (bytes == 0 || !write_queue->IsAsync()) {
    return;
  }
  absl::MutexLock guard(lock);
  if (closed) {
    // a failure already cleared all external pending bytes via
    // CancelPendingWritesAfterFailure
    return;
  }
  D_ASSERT(external_pending_bytes >= bytes);
  if (external_pending_bytes >= bytes) {
    external_pending_bytes -= bytes;
  }
}

void ManagedAsyncWriteQueue::SchedulePendingWrites(SchedulePolicy policy) {
  if (!write_queue->IsAsync()) {
    VerifyOpen();
    return;
  }
  SchedulePendingWritesInternal(policy);
}

void ManagedAsyncWriteQueue::SchedulePendingWritesInternal(
  SchedulePolicy policy) {
  if (!write_queue->IsAsync()) {
    return;
  }

  while (true) {
    AsyncWriteRequest request;
    if (!TakePendingWriteRequest(request, policy)) {
      return;
    }
    write_queue->Submit(std::move(request));
  }
}

void ManagedAsyncWriteQueue::UpdateMemoryState() {
  if (!memory_governor.IsActive()) {
    return;
  }

  idx_t current_pending_bytes;
  {
    absl::MutexLock guard(lock);
    current_pending_bytes = TotalPendingBytes();
  }
  memory_governor.UpdateReservation(current_pending_bytes);
}

idx_t ManagedAsyncWriteQueue::SubmittedByteWindow() const {
  constexpr auto kTaskBudget = AsyncWriteConfig::DRAIN_TASK_BYTE_BUDGET;
  const auto max_tasks = write_queue->MaxActiveTasks();
  if (max_tasks > std::numeric_limits<idx_t>::max() / kTaskBudget) {
    return std::numeric_limits<idx_t>::max();
  }
  return max_tasks * kTaskBudget;
}

bool ManagedAsyncWriteQueue::TakePendingWriteRequest(AsyncWriteRequest& request,
                                                     SchedulePolicy policy) {
  absl::MutexLock guard(lock);
  if (pending_writes.empty()) {
    return false;
  }
  if (policy == SchedulePolicy::THRESHOLD) {
    if (submitted_bytes >= SubmittedByteWindow()) {
      return false;
    }
    if (submitted_requests > 0 &&
        pending_bytes < AsyncWriteConfig::DRAIN_TASK_BYTE_BUDGET) {
      return false;
    }
  }

  auto completion =
    CreateCompletionAccounting(pending_writes.front().completion);
  request = std::move(pending_writes.front());
  pending_writes.pop_front();
  const auto request_size = request.Size();
  D_ASSERT(pending_bytes >= request_size);
  pending_bytes -= request_size;
  submitted_bytes += request_size;
  submitted_requests++;
  request.completion = std::move(completion);
  return true;
}

AsyncWriteCompletionCallback ManagedAsyncWriteQueue::CreateCompletionAccounting(
  const AsyncWriteCompletionCallback& user_completion) {
  return
    [this, user_completion](idx_t offset, idx_t size,
                            optional_ptr<const irs::pg::SqlErrorData> error) {
      CompleteSubmittedWrite(offset, size, error);
      if (user_completion) {
        user_completion(offset, size, error);
      }
    };
}

void ManagedAsyncWriteQueue::CompleteSubmittedWrite(
  idx_t offset, idx_t size, optional_ptr<const irs::pg::SqlErrorData> error) {
  bool refill = false;
  {
    absl::MutexLock guard(lock);
    D_ASSERT(submitted_requests > 0);
    submitted_requests--;
    D_ASSERT(submitted_bytes >= size);
    submitted_bytes -= size;
    refill = !error && !closed && !pending_writes.empty();
  }
  if (refill) {
    SchedulePendingWritesInternal();
  }
}

void ManagedAsyncWriteQueue::ApplyBackpressure() {
  if (!write_queue->IsAsync()) {
    VerifyOpen();
    return;
  }
  RethrowTaskError();
  UpdateMemoryState();
  SchedulePendingWrites();
  while (true) {
    idx_t current_pending_bytes;
    {
      absl::MutexLock guard(lock);
      // external bytes a stream wrapper has not adopted yet are still pending
      current_pending_bytes = TotalPendingBytes();
    }
    if (current_pending_bytes <= BackpressureBudget()) {
      return;
    }
    SchedulePendingWrites(SchedulePolicy::FORCE);
    write_queue->WorkOnPendingTask();
    RethrowTaskError();
  }
}

void ManagedAsyncWriteQueue::WaitAll() {
  if (Closed() || !write_queue->IsAsync()) {
    RethrowTaskError();
    return;
  }

  try {
    UpdateMemoryState();
    while (true) {
      if (!write_queue->HasError()) {
        SchedulePendingWritesInternal(SchedulePolicy::FORCE);
      }
      write_queue->Flush();
      absl::MutexLock guard(lock);
      if (Drained()) {
        break;
      }
      if (pending_writes.empty() && pending_bytes == 0 &&
          submitted_bytes == 0 && submitted_requests == 0) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG(
            "ManagedAsyncWriteQueue still tracks external pending writes"));
      }
    }
  } catch (...) {
    try {
      write_queue->Flush();
    } catch (...) {
    }
    throw;
  }

  RethrowTaskError();
}

void ManagedAsyncWriteQueue::VerifyDrained() const {
  if (!Drained()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("ManagedAsyncWriteQueue still owns registered writes"));
  }
}

void ManagedAsyncWriteQueue::CancelPendingWritesAfterFailure(
  const irs::pg::SqlErrorData& error) noexcept {
  std::deque<AsyncWriteRequest> writes;
  {
    absl::MutexLock guard(lock);
    D_ASSERT(submitted_requests == 0);
    D_ASSERT(submitted_bytes == 0);
    if (submitted_requests != 0 || submitted_bytes != 0) {
      return;
    }

    writes = std::move(pending_writes);
    pending_bytes = 0;
    external_pending_bytes = 0;
    closed = true;
  }

  // Pending writes were never submitted, so request.completion is still the
  // raw user callback (if any).
  FailRequests(writes, error);
}

void ManagedAsyncWriteQueue::Close() {
  if (Closed()) {
    RethrowTaskError();
    return;
  }

  try {
    WaitAll();
    write_queue->Close();
    ReleaseMemoryReservation();
  } catch (...) {
    auto error = std::current_exception();
    try {
      write_queue->Close();
    } catch (...) {
    }
    auto error_data = irs::pg::ToSqlError(error);
    CancelPendingWritesAfterFailure(error_data);
    try {
      ReleaseMemoryReservation();
    } catch (...) {
    }
    std::rethrow_exception(error);
  }

  absl::MutexLock guard(lock);
  VerifyDrained();
  closed = true;
}

void ManagedAsyncWriteQueue::AbortWrites() {
  std::deque<AsyncWriteRequest> writes;
  {
    absl::MutexLock guard(lock);
    if (closed) {
      return;
    }
    closed = true;
    writes = std::move(pending_writes);
    pending_bytes = 0;
    external_pending_bytes = 0;
  }

  const auto abort_error = SQL_ERROR_DATA(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                                          ERR_MSG("Async writes aborted"));
  FailRequests(writes, abort_error);

  std::exception_ptr error;
  try {
    write_queue->AbortWrites();
  } catch (...) {
    error = std::current_exception();
  }
  try {
    ReleaseMemoryReservation();
  } catch (...) {
    if (!error) {
      error = std::current_exception();
    }
  }
  {
    absl::MutexLock guard(lock);
    VerifyDrained();
  }
  if (error) {
    std::rethrow_exception(error);
  }
}

bool ManagedAsyncWriteQueue::Closed() {
  absl::MutexLock guard(lock);
  return closed;
}

void ManagedAsyncWriteQueue::VerifyOpen() const {
  if (closed) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Cannot use closed ManagedAsyncWriteQueue"));
  }
}

void ManagedAsyncWriteQueue::Write(data_ptr_t buffer, idx_t size,
                                   idx_t offset) {
  if (size == 0) {
    return;
  }
  target.Write(buffer, size, offset);
}

ManagedAsyncWriteStreamQueue::PendingWrite::PendingWrite(
  std::unique_ptr<AsyncWritePayload> payload_p, idx_t offset_p)
  : payload(std::move(payload_p)), offset(offset_p) {}

idx_t ManagedAsyncWriteStreamQueue::PendingWrite::Size() const {
  return payload->Size();
}

class ManagedAsyncWriteStreamQueue::CoalescedWritePayload
  : public AsyncWritePayload {
 public:
  CoalescedWritePayload(ClientContext& client_context_p,
                        std::deque<PendingWrite> writes_p, idx_t size_p)
    : client_context(client_context_p),
      writes(std::move(writes_p)),
      size(size_p) {}

  data_ptr_t Ptr() override {
    if (writes.size() == 1) {
      return writes.front().payload->Ptr();
    }
    if (!coalesced.get()) {
      coalesced = BufferAllocator::Get(client_context).Allocate(size);
      idx_t offset = 0;
      for (auto& write : writes) {
        auto current_size = write.Size();
        memcpy(coalesced.get() + offset, write.payload->Ptr(), current_size);
        offset += current_size;
        write.payload.reset();
      }
      D_ASSERT(offset == size);
      writes.clear();
    }
    return coalesced.get();
  }

  idx_t Size() const override { return size; }

 private:
  ClientContext& client_context;
  std::deque<PendingWrite> writes;
  AllocatedData coalesced;
  idx_t size;
};

ManagedAsyncWriteStreamQueue::ManagedAsyncWriteStreamQueue(
  ClientContext& client_context_p, ManagedAsyncWriteStreamTarget& target_p)
  : client_context(client_context_p), target(target_p) {
  auto local_file = target.IsLocalFile();
  coalesce_threshold = local_file ? AsyncWriteConfig::LOCAL_COALESCE_THRESHOLD
                                  : AsyncWriteConfig::REMOTE_COALESCE_THRESHOLD;
  first_task_schedule_threshold = local_file ? 1 : coalesce_threshold;
  limit_coalesced_write_size = local_file;

  write_mode = target.GetWriteMode();
  // Explicit-offset writes let multiple async requests drain one remote write
  // queue concurrently. Sequential writes keep one request active because they
  // use the file handle's shared stream position, and a local file keeps one
  // because its file system serializes the writes to one file: more writers
  // only spin on its lock.
  const auto concurrent =
    write_mode != FileWriteMode::SEQUENTIAL && !local_file;

  AsyncWriteTarget& async_target = *this;
  write_queue = std::make_unique<ManagedAsyncWriteQueue>(
    client_context, async_target, target.WritesMayBlock(), concurrent);
}

ManagedAsyncWriteStreamQueue::~ManagedAsyncWriteStreamQueue() {
  absl::MutexLock guard(lock);
  D_ASSERT(batch_depth == 0 && Drained());
}

void ManagedAsyncWriteStreamQueue::RegisterWrite(
  std::unique_ptr<AsyncWritePayload> payload, idx_t offset,
  ScheduleMode schedule_mode) {
  RethrowTaskError();
  if (!payload || payload->Size() == 0) {
    return;
  }

  auto write_size = payload->Size();
  if (!write_queue->IsAsync()) {
    VerifyOpen();
    auto next_offset = ValidateRegistrationOffset(offset, write_size);
    Write(payload->Ptr(), write_size, offset);
    next_registration_offset = next_offset;
    return;
  }

  // Completion-driven refills may schedule pending_writes as soon as they are
  // visible.
  write_queue->AddExternalPendingBytes(write_size, false);
  bool inserted = false;
  bool update_memory = true;
  try {
    {
      absl::MutexLock guard(lock);
      if (local_error.errcode) {
        irs::ThrowSqlError(local_error);
      }
      VerifyOpen();
      auto next_offset = ValidateRegistrationOffset(offset, write_size);
      pending_writes.emplace_back(std::move(payload), offset);
      pending_bytes += write_size;
      next_registration_offset = next_offset;
      update_memory = batch_depth == 0;
      inserted = true;
    }
  } catch (...) {
    if (!inserted) {
      write_queue->DiscardExternalPendingBytes(write_size);
    }
    throw;
  }
  if (update_memory) {
    write_queue->UpdateMemoryState();
  }
  if (schedule_mode == ScheduleMode::ALLOW) {
    SchedulePendingWrites();
  }
}

void ManagedAsyncWriteStreamQueue::BeginBatch() {
  if (!write_queue->IsAsync()) {
    VerifyOpen();
    return;
  }
  RethrowTaskError();
  absl::MutexLock guard(lock);
  if (local_error.errcode) {
    irs::ThrowSqlError(local_error);
  }
  VerifyOpen();
  batch_depth++;
}

void ManagedAsyncWriteStreamQueue::SchedulePendingWrites(
  SchedulePolicy policy) {
  if (!write_queue->IsAsync()) {
    VerifyOpen();
    return;
  }
  RethrowTaskError();
  SchedulePendingWritesInternal(policy);
}

void ManagedAsyncWriteStreamQueue::SchedulePendingWritesInternal(
  SchedulePolicy policy) {
  if (!write_queue->IsAsync()) {
    return;
  }

  absl::MutexLock submission_guard(submission_lock);
  while (true) {
    AsyncWriteRequest request;
    try {
      RethrowTaskError();
      if (!TakePendingWriteRequest(request, policy)) {
        return;
      }
    } catch (...) {
      FailLocalScheduling(irs::pg::ToSqlError(std::current_exception()));
      RethrowTaskError();
    }

    SDB_IF_FAILURE("async_write_fails_during_handover") {
      const auto others_finished = [&] {
        absl::MutexLock guard(lock);
        return submitted_requests == 1 &&
               (!local_error.errcode || write_queue->HasError());
      };
      while (!others_finished()) {
        TaskScheduler::YieldThread();
      }
    }

    auto request_size = request.Size();
    irs::pg::SqlErrorData adoption_error;
    auto adoption =
      write_queue->TryAdoptAccountedWrite(request, adoption_error);
    if (adoption == ManagedAsyncWriteQueue::AccountedWriteAdoption::REJECTED) {
      FailLocalScheduling(std::move(adoption_error), request_size);
      RethrowTaskError();
    }

    try {
      write_queue->SchedulePendingWrites(SchedulePolicy::FORCE);
    } catch (...) {
      FailLocalScheduling(irs::pg::ToSqlError(std::current_exception()));
      RethrowTaskError();
    }
  }
}

idx_t ManagedAsyncWriteStreamQueue::SelectPendingWriteEnd(
  idx_t start, idx_t& selected_bytes) const {
  D_ASSERT(start < pending_writes.size());
  constexpr auto kTaskBudget = AsyncWriteConfig::DRAIN_TASK_BYTE_BUDGET;
  static_assert(kTaskBudget >= AsyncWriteConfig::LOCAL_COALESCE_THRESHOLD &&
                kTaskBudget >= AsyncWriteConfig::REMOTE_COALESCE_THRESHOLD);
  selected_bytes = 0;
  idx_t end = start;
  while (end < pending_writes.size()) {
    auto write_size = pending_writes[end].Size();
    if (selected_bytes > 0 && selected_bytes + write_size > kTaskBudget) {
      break;
    }
    selected_bytes += write_size;
    end++;
    if (selected_bytes >= kTaskBudget) {
      break;
    }
  }
  D_ASSERT(end > start);
  return end;
}

idx_t ManagedAsyncWriteStreamQueue::SelectPhysicalWriteEnd(
  idx_t start, idx_t& selected_bytes) const {
  D_ASSERT(start < pending_writes.size());
  selected_bytes = 0;
  if (coalesce_threshold == 0) {
    selected_bytes = pending_writes[start].Size();
    return start + 1;
  }

  auto write_size = pending_writes[start].Size();
  if (write_size >= coalesce_threshold) {
    selected_bytes = write_size;
    return start + 1;
  }

  auto write_offset = pending_writes[start].offset;
  if (limit_coalesced_write_size) {
    idx_t end = start;
    while (end < pending_writes.size()) {
      auto next_size = pending_writes[end].Size();
      if (next_size >= coalesce_threshold ||
          selected_bytes + next_size > coalesce_threshold) {
        break;
      }
      VerifyContiguousWrite(pending_writes[end], write_offset + selected_bytes);
      selected_bytes += next_size;
      end++;
    }
    D_ASSERT(end > start);
    return end;
  }

  idx_t selected_budget_bytes;
  auto budget_end = SelectPendingWriteEnd(start, selected_budget_bytes);
  idx_t small_run_size = 0;
  idx_t small_run_end = start;
  while (small_run_end < budget_end &&
         pending_writes[small_run_end].Size() < coalesce_threshold) {
    VerifyContiguousWrite(pending_writes[small_run_end],
                          write_offset + small_run_size);
    small_run_size += pending_writes[small_run_end].Size();
    small_run_end++;
  }

  idx_t end = start;
  while (end < small_run_end) {
    auto next_size = pending_writes[end].Size();
    selected_bytes += next_size;
    end++;
    auto remaining_after_next = small_run_size - selected_bytes;
    if (selected_bytes >= coalesce_threshold &&
        (remaining_after_next == 0 ||
         remaining_after_next >= coalesce_threshold)) {
      break;
    }
  }
  D_ASSERT(end > start);
  return end;
}

bool ManagedAsyncWriteStreamQueue::TakePendingWriteRequest(
  AsyncWriteRequest& request, SchedulePolicy policy) {
  AsyncWriteCompletionCallback completion =
    [this](idx_t offset, idx_t size,
           optional_ptr<const irs::pg::SqlErrorData> error) {
      CompleteSubmittedWrite(offset, size, error);
    };

  absl::MutexLock guard(lock);
  if (local_error.errcode) {
    irs::ThrowSqlError(local_error);
  }
  if (pending_writes.empty() || batch_depth > 0) {
    return false;
  }
  if (write_mode == FileWriteMode::SEQUENTIAL && submitted_requests > 0) {
    // Cursor targets write through the file handle's current position, so only
    // one request may be active.
    return false;
  }
  if (policy == SchedulePolicy::THRESHOLD) {
    if (pending_bytes < first_task_schedule_threshold && submitted_bytes == 0) {
      return false;
    }
    if (submitted_bytes >= write_queue->SubmittedByteWindow()) {
      return false;
    }
    if (submitted_requests > 0 &&
        pending_bytes < AsyncWriteConfig::DRAIN_TASK_BYTE_BUDGET) {
      return false;
    }
  }

  idx_t selected_bytes = 0;
  auto end = SelectPhysicalWriteEnd(0, selected_bytes);
  if (policy == SchedulePolicy::THRESHOLD &&
      selected_bytes < first_task_schedule_threshold) {
    return false;
  }

  auto write_offset = pending_writes.front().offset;
  std::deque<PendingWrite> writes;
  for (idx_t write_idx = 0; write_idx < end; write_idx++) {
    writes.push_back(std::move(pending_writes.front()));
    pending_writes.pop_front();
  }
  auto payload = CreatePayload(std::move(writes), selected_bytes);
  if (write_mode == FileWriteMode::CONCURRENT_SEQUENTIAL) {
    // Materialize one pending concurrent-sequential physical request before
    // publishing it to the lower queue.
    payload->Ptr();
  }
  auto prepared_request =
    AsyncWriteRequest(std::move(payload), write_offset, std::move(completion));
  D_ASSERT(pending_bytes >= selected_bytes);
  pending_bytes -= selected_bytes;
  submitted_bytes += selected_bytes;
  submitted_requests++;
  request = std::move(prepared_request);
  return true;
}

std::unique_ptr<AsyncWritePayload> ManagedAsyncWriteStreamQueue::CreatePayload(
  std::deque<PendingWrite> writes, idx_t size) {
  D_ASSERT(!writes.empty());
  if (writes.size() == 1) {
    return std::move(writes.front().payload);
  }
  return std::make_unique<CoalescedWritePayload>(client_context,
                                                 std::move(writes), size);
}

void ManagedAsyncWriteStreamQueue::CompleteSubmittedWrite(
  idx_t offset, idx_t size, optional_ptr<const irs::pg::SqlErrorData> error) {
>>>>>>> origin/main
  SDB_IF_FAILURE("async_write_fails_during_handover") {
    const absl::MutexLock guard(lock);
    const auto alone = [&]() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
      return failed || writers - idle_writers == 1;
    };
    lock.Await(absl::Condition(&alone));
  }
<<<<<<< HEAD
  in_order.unlock();
  if (sequential) {
    file.Write(context, data, request.size);
=======
  bool refill = false;
  auto refill_policy = SchedulePolicy::THRESHOLD;
  idx_t discarded_bytes = 0;
  {
    absl::MutexLock guard(lock);
    D_ASSERT(submitted_requests > 0);
    submitted_requests--;
    D_ASSERT(submitted_bytes >= size);
    submitted_bytes -= size;
    if (error && !closed && !local_error.errcode) {
      discarded_bytes = LatchError(*error);
    }
    refill = !error && !closed && !local_error.errcode && batch_depth == 0 &&
             !pending_writes.empty();
    if (force_completion_refill) {
      refill_policy = SchedulePolicy::FORCE;
    }
  }
  write_queue->DiscardExternalPendingBytes(discarded_bytes);
  if (refill) {
    SchedulePendingWritesInternal(refill_policy);
  }
}

idx_t ManagedAsyncWriteStreamQueue::DropPendingWrites() {
  pending_writes.clear();
  batch_depth = 0;
  force_completion_refill = false;
  return std::exchange(pending_bytes, 0);
}

idx_t ManagedAsyncWriteStreamQueue::LatchError(irs::pg::SqlErrorData error) {
  D_ASSERT(!local_error.errcode);
  local_error = std::move(error);
  return DropPendingWrites();
}

void ManagedAsyncWriteStreamQueue::FailLocalScheduling(
  irs::pg::SqlErrorData error, idx_t unaccepted_size) {
  auto discarded_bytes = unaccepted_size;
  {
    absl::MutexLock guard(lock);
    if (unaccepted_size > 0) {
      D_ASSERT(submitted_requests > 0);
      submitted_requests--;
      D_ASSERT(submitted_bytes >= unaccepted_size);
      submitted_bytes -= unaccepted_size;
    }
    if (!local_error.errcode) {
      discarded_bytes += LatchError(std::move(error));
    }
  }
  write_queue->DiscardExternalPendingBytes(discarded_bytes);
}

void ManagedAsyncWriteStreamQueue::ApplyBackpressure() {
  if (!write_queue->IsAsync()) {
    VerifyOpen();
    return;
  }
  RethrowTaskError();
  if (HasOpenBatch()) {
    return;
  }
  write_queue->UpdateMemoryState();
  SchedulePendingWrites();
  while (true) {
    idx_t current_pending_bytes;
    {
      absl::MutexLock guard(lock);
      if (batch_depth > 0) {
        return;
      }
      current_pending_bytes = TotalPendingBytes();
    }
    if (current_pending_bytes <= write_queue->BackpressureBudget()) {
      return;
    }
    SchedulePendingWrites(SchedulePolicy::FORCE);
    write_queue->ApplyBackpressure();
    RethrowTaskError();
  }
}

void ManagedAsyncWriteStreamQueue::WaitAll(BatchDrainMode batch_drain_mode) {
  if (Closed() || !write_queue->IsAsync()) {
    RethrowTaskError();
    return;
  }

  const auto preserve_batch =
    batch_drain_mode == BatchDrainMode::PRESERVE_BATCH;
  idx_t previous_batch_depth = 0;
  bool batch_opened_for_drain = false;

  // Flush/Close must drain registered writes even if the caller currently has
  // scheduling batched off. Flush restores that batch state, while Close
  // intentionally leaves it closed.
  auto open_batch_for_drain = [&] {
    if (batch_opened_for_drain) {
      return;
    }
    absl::MutexLock guard(lock);
    previous_batch_depth = batch_depth;
    batch_depth = 0;
    batch_opened_for_drain = true;
  };
  auto restore_batch = [&] {
    if (!preserve_batch || !batch_opened_for_drain) {
      return;
    }
    absl::MutexLock guard(lock);
    batch_depth = previous_batch_depth;
  };
  auto set_force_completion_refill = [&](bool enabled) {
    absl::MutexLock guard(lock);
    force_completion_refill = enabled;
  };

  try {
    open_batch_for_drain();
    set_force_completion_refill(true);
    write_queue->UpdateMemoryState();
    while (true) {
      if (!write_queue->HasError()) {
        SchedulePendingWritesInternal(SchedulePolicy::FORCE);
      }
      write_queue->WaitAll();
      absl::MutexLock guard(lock);
      if (Drained()) {
        break;
      }
    }
  } catch (...) {
    try {
      open_batch_for_drain();
      set_force_completion_refill(true);
      write_queue->WaitAll();
    } catch (...) {
    }
    set_force_completion_refill(false);
    restore_batch();
    throw;
  }

  set_force_completion_refill(false);
  restore_batch();
  RethrowTaskError();
}

void ManagedAsyncWriteStreamQueue::VerifyDrained() const {
  if (batch_depth != 0 || !Drained()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("ManagedAsyncWriteStreamQueue still owns registered writes"));
  }
}

void ManagedAsyncWriteStreamQueue::CancelPendingWritesAfterFailure() noexcept {
  idx_t discarded_bytes;
  {
    absl::MutexLock guard(lock);
    D_ASSERT(submitted_requests == 0);
    D_ASSERT(submitted_bytes == 0);
    if (submitted_requests != 0 || submitted_bytes != 0) {
      return;
    }

    discarded_bytes = DropPendingWrites();
    closed = true;
  }
  write_queue->DiscardExternalPendingBytes(discarded_bytes);
}

void ManagedAsyncWriteStreamQueue::Close() {
  if (Closed()) {
    RethrowTaskError();
    return;
  }

  try {
    WaitAll(BatchDrainMode::FORCE_CLOSE_BATCH);
    write_queue->Close();
  } catch (...) {
    auto error = std::current_exception();
    try {
      write_queue->Close();
    } catch (...) {
    }
    CancelPendingWritesAfterFailure();
    try {
      ReleaseMemoryReservation();
    } catch (...) {
    }
    std::rethrow_exception(error);
  }

  absl::MutexLock guard(lock);
  VerifyDrained();
  closed = true;
}

void ManagedAsyncWriteStreamQueue::AbortWrites() {
  std::exception_ptr error;
  std::unique_lock<absl::Mutex> submission_guard(submission_lock);
  idx_t discarded_bytes;
  irs::pg::SqlErrorData failure;
  {
    absl::MutexLock guard(lock);
    if (closed) {
      return;
    }
    closed = true;
    discarded_bytes = DropPendingWrites();
    failure = local_error;
  }
  write_queue->DiscardExternalPendingBytes(discarded_bytes);
  // After closing and discarding, release the lock before draining completions
  // that may be waiting to refill.
  submission_guard.unlock();
  try {
    write_queue->AbortWrites();
  } catch (...) {
    error = std::current_exception();
  }
  {
    absl::MutexLock guard(lock);
    VerifyDrained();
  }
  if (failure.errcode) {
    irs::ThrowSqlError(std::move(failure));
  }
  if (error) {
    std::rethrow_exception(error);
  }
}

void ManagedAsyncWriteStreamQueue::ResetNextOffset(idx_t offset) {
  RethrowTaskError();
  absl::MutexLock guard(lock);
  if (local_error.errcode) {
    irs::ThrowSqlError(local_error);
  }
  VerifyOpen();
  VerifyDrained();
  next_registration_offset = offset;
}

void ManagedAsyncWriteStreamQueue::RethrowTaskError() {
  {
    absl::MutexLock guard(lock);
    if (local_error.errcode) {
      irs::ThrowSqlError(local_error);
    }
  }
  write_queue->RethrowTaskError();
}

idx_t ManagedAsyncWriteStreamQueue::ValidateRegistrationOffset(
  idx_t offset, idx_t write_size) const {
  if (offset != next_registration_offset) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("ManagedAsyncWriteStreamQueue only supports "
                            "contiguous writes: expected offset ",
                            next_registration_offset, ", got ", offset));
  }
  return NextWriteOffset(offset, write_size);
}

bool ManagedAsyncWriteStreamQueue::Closed() {
  absl::MutexLock guard(lock);
  return closed;
}

void ManagedAsyncWriteStreamQueue::VerifyOpen() const {
  if (closed) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Cannot use closed ManagedAsyncWriteStreamQueue"));
  }
}

void ManagedAsyncWriteStreamQueue::VerifyContiguousWrite(
  const PendingWrite& write, idx_t expected_offset) const {
  if (write.offset != expected_offset) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("ManagedAsyncWriteStreamQueue only supports "
                            "contiguous writes: expected offset ",
                            expected_offset, ", got ", write.offset));
  }
}

idx_t ManagedAsyncWriteStreamQueue::NextWriteOffset(idx_t offset,
                                                    idx_t write_size) const {
  if (write_size > std::numeric_limits<idx_t>::max() - offset) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("ManagedAsyncWriteStreamQueue write offset overflow"));
  }
  return offset + write_size;
}

void ManagedAsyncWriteStreamQueue::Write(data_ptr_t buffer, idx_t size,
                                         idx_t offset) {
  if (size == 0) {
    return;
  }
  if (write_mode != FileWriteMode::SEQUENTIAL) {
    target.Write(buffer, size, offset);
>>>>>>> origin/main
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
  std::deque<Pending> dropped;
  const absl::MutexLock guard(lock);
  failed = true;
  pending_bytes = 0;
  pending.swap(dropped);
}

}  // namespace duckdb
