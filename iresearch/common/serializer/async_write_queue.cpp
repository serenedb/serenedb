////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/common/serializer/async_write_queue.hpp"

#include <absl/cleanup/cleanup.h>

#include <algorithm>
#include <cstring>
#include <exception>
#include <mutex>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/fault_points.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/storage/buffer_manager.hpp"

namespace duckdb {

static ErrorData ErrorDataFromExceptionPtr(
  const std::exception_ptr& error_ptr) {
  try {
    std::rethrow_exception(error_ptr);
  } catch (const std::exception& ex) {
    return ErrorData(ex);
  } catch (...) {  // LCOV_EXCL_START
    return ErrorData("Unknown exception during async write");
  }  // LCOV_EXCL_STOP
}

AsyncWriteRequest::AsyncWriteRequest(
  std::unique_ptr<AsyncWritePayload> payload_p, idx_t offset_p,
  AsyncWriteCompletionCallback completion_p)
  : payload(std::move(payload_p)),
    offset(offset_p),
    completion(std::move(completion_p)) {}

idx_t AsyncWriteRequest::Size() const { return payload ? payload->Size() : 0; }

AsyncWriteQueue::PendingRequest::PendingRequest(AsyncWriteRequest request_p,
                                                idx_t size_p) noexcept
  : request(std::move(request_p)), size(size_p) {}

idx_t AsyncWriteQueue::PendingRequest::Size() const { return size; }

class AsyncWriteQueueTask : public BaseExecutorTask {
 public:
  AsyncWriteQueueTask(AsyncWriteQueue& queue_p, TaskExecutor& executor)
    : BaseExecutorTask(executor), queue(queue_p) {}

  ~AsyncWriteQueueTask() override {
    if (!settled) {
      queue.CancelScheduledTask();
    }
  }

  void ExecuteTask() override {
    settled = true;
    queue.DrainRequests();
  }

  void Cancel() override {
    settled = true;
    queue.CancelScheduledTask();
  }

 private:
  AsyncWriteQueue& queue;
  bool settled = false;
};

AsyncWriteQueue::AsyncWriteQueue(ClientContext& client_context_p,
                                 AsyncWriteTarget& target_p, bool async,
                                 bool concurrent)
  : client_context(client_context_p), target(target_p) {
  auto async_threads = TaskScheduler::QueryAsyncThreads(client_context);
  max_active_tasks = concurrent ? std::max<idx_t>(async_threads, 1) : 1;
  if (!async || async_threads == 0) {
    return;
  }
  executor =
    std::make_unique<TaskExecutor>(client_context, TaskSchedulerType::ASYNC);
}

AsyncWriteQueue::~AsyncWriteQueue() {
  absl::MutexLock guard(lock);
#ifdef D_ASSERT_IS_ENABLED
  auto drained = pending_requests.empty() && pending_bytes == 0 &&
                 in_flight_bytes == 0 && active_tasks == 0 &&
                 pending_tasks == 0 && scheduled_pending_bytes == 0 &&
                 pending_task_bytes.empty();
  D_ASSERT(closed || drained);
  D_ASSERT(!closed || drained);
#endif
}

bool AsyncWriteQueue::IsAsync() const { return executor != nullptr; }

bool AsyncWriteQueue::HasError() { return executor && executor->HasError(); }

void AsyncWriteQueue::Submit(AsyncWriteRequest request) {
  if (!request.payload || request.Size() == 0) {
    return;
  }
  auto request_size = request.Size();
  if (executor && executor->HasError()) {
    auto error = executor->GetError();
    request.payload.reset();
    CompleteRequest(request, request_size, error);
    error.Throw();
  }
  if (!executor) {
    VerifyOpen();
    WriteRequest(std::move(request));
    return;
  }

  try {
    absl::MutexLock guard(lock);
    VerifyOpen();
    pending_requests.emplace_back(std::move(request), request_size);
    pending_bytes += request_size;
  } catch (...) {
    auto error_ptr = std::current_exception();
    auto error = ErrorDataFromExceptionPtr(error_ptr);
    request.payload.reset();
    CompleteRequest(request, request_size, error);
    std::rethrow_exception(error_ptr);
  }
  ScheduleTasksInternal();
}

idx_t AsyncWriteQueue::TaskByteBudget() const { return task_byte_budget; }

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
      continue;
    }

    if (selected_bytes > 0 && selected_bytes + request_size > byte_budget) {
      break;
    }
    selected_bytes += request_size;
    if (selected_bytes >= byte_budget) {
      break;
    }
  }

  D_ASSERT(skipped_bytes == skip_bytes);
  D_ASSERT(selected_bytes > 0);
  return selected_bytes;
}

void AsyncWriteQueue::ScheduleTasksInternal(bool force) {
  if (!executor) {
    return;
  }
  idx_t schedule_count = 0;
  std::deque<idx_t, irs::TrackedAllocator<idx_t>> task_bytes;
  {
    absl::MutexLock guard(lock);
    if (closed) {
      return;
    }
    idx_t scheduled_bytes = 0;
    while (scheduled_pending_bytes + scheduled_bytes < pending_bytes &&
           active_tasks + schedule_count < max_active_tasks) {
      auto selected_bytes =
        SelectPendingRequestBytes(scheduled_pending_bytes + scheduled_bytes);
      auto task_budget = TaskByteBudget();
      auto has_active_task = active_tasks + schedule_count > 0;
      if (!force && has_active_task && selected_bytes < task_budget) {
        break;
      }
      schedule_count++;
      scheduled_bytes += selected_bytes;
      task_bytes.push_back(selected_bytes);
    }
    active_tasks += schedule_count;
    pending_tasks += schedule_count;
    scheduled_pending_bytes += scheduled_bytes;
    for (auto bytes : task_bytes) {
      pending_task_bytes.push_back(bytes);
    }
  }
  for (idx_t task_idx = 0; task_idx < schedule_count; task_idx++) {
    std::unique_ptr<AsyncWriteQueueTask> task;
    try {
      task = std::make_unique<AsyncWriteQueueTask>(*this, *executor);
    } catch (...) {
      CancelScheduledTasks(schedule_count - task_idx);
      throw;
    }
    try {
      executor->ScheduleTask(std::move(task));
    } catch (...) {
      // The task destructor releases this task's slot. Release the slots for
      // tasks not yet created.
      CancelScheduledTasks(schedule_count - task_idx - 1);
      throw;
    }
  }
}

idx_t AsyncWriteQueue::TakeRequests(
  std::deque<PendingRequest, irs::TrackedAllocator<PendingRequest>>& requests) {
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
    return 0;
  }

  idx_t request_bytes = 0;
  while (!pending_requests.empty() && request_bytes < selected_bytes) {
    request_bytes += pending_requests.front().Size();
    requests.push_back(std::move(pending_requests.front()));
    pending_requests.pop_front();
  }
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

void AsyncWriteQueue::CancelScheduledTask() { CancelScheduledTasks(1); }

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
  std::deque<PendingRequest, irs::TrackedAllocator<PendingRequest>> requests;
  idx_t task_size = 0;
  absl::Cleanup finish = [&] { FinishTask(task_size); };
  task_size = TakeRequests(requests);
  if (requests.empty()) {
    return;
  }
  idx_t request_idx = 0;
  try {
    for (; request_idx < requests.size(); request_idx++) {
      WriteRequest(std::move(requests[request_idx].request));
    }
  } catch (...) {
    auto error_ptr = std::current_exception();
    auto error = ErrorDataFromExceptionPtr(error_ptr);
    request_idx++;
    for (; request_idx < requests.size(); request_idx++) {
      auto& request = requests[request_idx].request;
      auto request_size = requests[request_idx].Size();
      request.payload.reset();
      CompleteRequest(request, request_size, error);
    }
    std::rethrow_exception(error_ptr);
  }
  std::move(finish).Invoke();
  ScheduleTasksInternal();
}

void AsyncWriteQueue::CompleteRequest(AsyncWriteRequest& request, idx_t size,
                                      optional_ptr<const ErrorData> error) {
  if (request.completion) {
    request.completion(request.offset, size, error);
  }
}

void AsyncWriteQueue::WriteRequest(AsyncWriteRequest request) {
  auto request_size = request.Size();
  ErrorData write_error;
  bool has_error = false;
  try {
    WriteBuffer(request.payload->Ptr(), request_size, request.offset);
  } catch (const std::exception& ex) {
    write_error = ErrorData(ex);
    has_error = true;
  } catch (...) {  // LCOV_EXCL_START
    write_error = ErrorData("Unknown exception during async write");
    has_error = true;
  }  // LCOV_EXCL_STOP

  request.payload.reset();
  if (has_error) {
    CompleteRequest(request, request_size, write_error);
    SDB_PARK_ONCE_ON_FAILURE("async_write_failure_completed");
    write_error.Throw();
  }
  CompleteRequest(request, request_size, nullptr);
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
#ifdef D_ASSERT_IS_ENABLED
  auto result = task->Execute(TaskExecutionMode::PROCESS_ALL);
  D_ASSERT(result != TaskExecutionResult::TASK_BLOCKED);
#else
  task->Execute(TaskExecutionMode::PROCESS_ALL);
#endif
  task.reset();
}

void AsyncWriteQueue::Flush() {
  bool already_closed;
  {
    absl::MutexLock guard(lock);
    already_closed = closed;
  }
  if (already_closed) {
    RethrowTaskError();
    return;
  }
  if (!executor) {
    RethrowTaskError();
    return;
  }

  {
    // join before leaving this scope, whether the scheduling succeeds or throws
    TaskExecutor::JoinGuard join(*executor);
    ScheduleTasksInternal(true);
  }
  RethrowTaskError();
}

void AsyncWriteQueue::VerifyDrained() const {
  if (!pending_requests.empty() || pending_bytes != 0 || in_flight_bytes != 0 ||
      active_tasks != 0 || pending_tasks != 0 || scheduled_pending_bytes != 0 ||
      !pending_task_bytes.empty()) {
    throw InternalException("AsyncWriteQueue still owns submitted writes");
  }
}

void AsyncWriteQueue::CancelPendingRequestsAfterFailure(
  const ErrorData& error) noexcept {
  std::deque<PendingRequest, irs::TrackedAllocator<PendingRequest>> requests;
  {
    absl::MutexLock guard(lock);
    D_ASSERT(active_tasks == 0);
    D_ASSERT(pending_tasks == 0);
    D_ASSERT(in_flight_bytes == 0);
    D_ASSERT(scheduled_pending_bytes == 0);
    D_ASSERT(pending_task_bytes.empty());
    if (active_tasks != 0 || pending_tasks != 0 || in_flight_bytes != 0 ||
        scheduled_pending_bytes != 0 || !pending_task_bytes.empty()) {
      return;
    }

    requests = std::move(pending_requests);
    pending_bytes = 0;
    closed = true;
  }

  for (auto& pending : requests) {
    auto request_size = pending.Size();
    auto& request = pending.request;
    request.payload.reset();
    try {
      CompleteRequest(request, request_size, error);
    } catch (...) {
    }
  }
}

void AsyncWriteQueue::Close() {
  bool already_closed;
  {
    absl::MutexLock guard(lock);
    already_closed = closed;
  }
  if (already_closed) {
    RethrowTaskError();
    return;
  }

  try {
    Flush();
  } catch (...) {
    auto error = std::current_exception();
    auto error_data = ErrorDataFromExceptionPtr(error);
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
  const ErrorData abort_error("Async writes aborted");
  CancelPendingRequestsAfterFailure(abort_error);
  RethrowTaskError();
}

void AsyncWriteQueue::VerifyOpen() const {
  if (closed) {
    throw InternalException("Cannot use closed AsyncWriteQueue");
  }
}

ManagedAsyncWriteQueue::PendingWrite::PendingWrite(AsyncWriteRequest request_p,
                                                   idx_t size_p) noexcept
  : request(std::move(request_p)), size(size_p) {}

idx_t ManagedAsyncWriteQueue::PendingWrite::Size() const { return size; }

ManagedAsyncWriteQueue::ManagedAsyncWriteQueue(ClientContext& client_context_p,
                                               AsyncWriteTarget& target_p,
                                               bool async, bool concurrent)
  : client_context(client_context_p),
    target(target_p),
    memory_governor(client_context_p) {
  auto async_threads = TaskScheduler::QueryAsyncThreads(client_context);
  max_active_drain_tasks = concurrent ? std::max<idx_t>(async_threads, 1) : 1;

  AsyncWriteTarget& async_target = *this;
  write_queue = std::make_unique<AsyncWriteQueue>(client_context, async_target,
                                                  async, concurrent);
}

ManagedAsyncWriteQueue::~ManagedAsyncWriteQueue() {
  absl::MutexLock guard(lock);
#ifdef D_ASSERT_IS_ENABLED
  auto drained = pending_writes.empty() && pending_bytes == 0 &&
                 external_pending_bytes == 0 && submitted_bytes == 0 &&
                 submitted_requests == 0;
  D_ASSERT(closed || drained);
  D_ASSERT(!closed || drained);
#endif
}

bool ManagedAsyncWriteQueue::IsAsync() const { return write_queue->IsAsync(); }

bool ManagedAsyncWriteQueue::HasError() { return write_queue->HasError(); }

ManagedAsyncWriteQueue::AccountedWriteAdoption
ManagedAsyncWriteQueue::TryAdoptAccountedWrite(AsyncWriteRequest& request,
                                               ErrorData& error) {
  try {
    if (!write_queue->IsAsync()) {
      throw InternalException(
        "Accounted async writes require an asynchronous write queue");
    }
    RethrowTaskError();

    auto request_size = request.Size();
    absl::MutexLock guard(lock);
    VerifyOpen();
    if (external_pending_bytes < request_size) {
      throw InternalException(
        "Accounted async write exceeds externally tracked bytes");
    }
    pending_writes.emplace_back(std::move(request), request_size);
    external_pending_bytes -= request_size;
    pending_bytes += request_size;
    return AccountedWriteAdoption::ACCEPTED;
  } catch (const std::exception& ex) {
    error = ErrorData(ex);
  } catch (...) {  // LCOV_EXCL_START
    error =
      ErrorData("Unknown exception while adopting an accounted async write");
  }  // LCOV_EXCL_STOP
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

void ManagedAsyncWriteQueue::UpdateMemoryState(MemoryUpdateMode mode) {
  (void)mode;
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

idx_t ManagedAsyncWriteQueue::BackpressureBudget() {
  return memory_governor.BackpressureBudget();
}

idx_t ManagedAsyncWriteQueue::DrainTaskByteBudget() const {
  return drain_task_byte_budget;
}

idx_t ManagedAsyncWriteQueue::TotalPendingBytes() const {
  return pending_bytes + external_pending_bytes + submitted_bytes;
}

idx_t ManagedAsyncWriteQueue::SubmittedByteWindow() const {
  auto task_budget = DrainTaskByteBudget();
  if (task_budget == 0) {
    return std::numeric_limits<idx_t>::max();
  }
  auto max_tasks = std::max<idx_t>(max_active_drain_tasks, 1);
  if (max_tasks > std::numeric_limits<idx_t>::max() / task_budget) {
    return std::numeric_limits<idx_t>::max();
  }
  return max_tasks * task_budget;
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
    if (submitted_requests > 0 && pending_bytes < DrainTaskByteBudget()) {
      return false;
    }
  }

  auto request_size = pending_writes.front().Size();
  auto completion =
    CreateCompletionAccounting(pending_writes.front().request.completion);
  request = std::move(pending_writes.front().request);
  pending_writes.pop_front();
  D_ASSERT(pending_bytes >= request_size);
  pending_bytes -= request_size;
  submitted_bytes += request_size;
  submitted_requests++;
  request.completion = std::move(completion);
  return true;
}

AsyncWriteCompletionCallback ManagedAsyncWriteQueue::CreateCompletionAccounting(
  const AsyncWriteCompletionCallback& user_completion) {
  return [this, user_completion](idx_t offset, idx_t size,
                                 optional_ptr<const ErrorData> error) {
    CompleteSubmittedWrite(offset, size, error);
    if (user_completion) {
      user_completion(offset, size, error);
    }
  };
}

void ManagedAsyncWriteQueue::CompleteSubmittedWrite(
  idx_t offset, idx_t size, optional_ptr<const ErrorData> error) {
  (void)offset;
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
  UpdateMemoryState(MemoryUpdateMode::FORCE);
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
  bool already_closed;
  {
    absl::MutexLock guard(lock);
    already_closed = closed;
  }
  if (already_closed) {
    RethrowTaskError();
    return;
  }
  if (!write_queue->IsAsync()) {
    RethrowTaskError();
    return;
  }

  try {
    UpdateMemoryState(MemoryUpdateMode::FORCE);
    while (true) {
      if (!write_queue->HasError()) {
        SchedulePendingWritesInternal(SchedulePolicy::FORCE);
      }
      write_queue->Flush();
      absl::MutexLock guard(lock);
      if (pending_writes.empty() && pending_bytes == 0 &&
          external_pending_bytes == 0 && submitted_bytes == 0 &&
          submitted_requests == 0) {
        break;
      }
      if (pending_writes.empty() && pending_bytes == 0 &&
          submitted_bytes == 0 && submitted_requests == 0) {
        throw InternalException(
          "ManagedAsyncWriteQueue still tracks external pending writes");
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
  if (!pending_writes.empty() || pending_bytes != 0 ||
      external_pending_bytes != 0 || submitted_bytes != 0 ||
      submitted_requests != 0) {
    throw InternalException(
      "ManagedAsyncWriteQueue still owns registered writes");
  }
}

void ManagedAsyncWriteQueue::CancelPendingWritesAfterFailure(
  const ErrorData& error) noexcept {
  std::deque<PendingWrite, irs::TrackedAllocator<PendingWrite>> writes;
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

  for (auto& pending : writes) {
    auto request_size = pending.Size();
    auto& request = pending.request;
    request.payload.reset();
    // Pending writes were never submitted, so request.completion is still the
    // raw user callback (if any).
    if (request.completion) {
      try {
        request.completion(request.offset, request_size, error);
      } catch (...) {
      }
    }
  }
}

void ManagedAsyncWriteQueue::Close() {
  bool already_closed;
  {
    absl::MutexLock guard(lock);
    already_closed = closed;
  }
  if (already_closed) {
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
    auto error_data = ErrorDataFromExceptionPtr(error);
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
  std::deque<PendingWrite, irs::TrackedAllocator<PendingWrite>> writes;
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

  const ErrorData abort_error("Async writes aborted");
  for (auto& pending : writes) {
    auto request_size = pending.Size();
    auto& request = pending.request;
    request.payload.reset();
    if (request.completion) {
      try {
        request.completion(request.offset, request_size, abort_error);
      } catch (...) {
      }
    }
  }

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

void ManagedAsyncWriteQueue::ReleaseMemoryReservation() {
  memory_governor.Release();
}

void ManagedAsyncWriteQueue::RethrowTaskError() {
  write_queue->RethrowTaskError();
}

void ManagedAsyncWriteQueue::VerifyOpen() const {
  if (closed) {
    throw InternalException("Cannot use closed ManagedAsyncWriteQueue");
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
  CoalescedWritePayload(
    ClientContext& client_context_p,
    std::deque<PendingWrite, irs::TrackedAllocator<PendingWrite>> writes_p,
    idx_t size_p)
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
  std::deque<PendingWrite, irs::TrackedAllocator<PendingWrite>> writes;
  AllocatedData coalesced;
  idx_t size;
};

class ManagedAsyncWriteStreamQueue::MaterializedWritePayload
  : public AsyncWritePayload {
 public:
  MaterializedWritePayload(data_ptr_t data_p, idx_t size_p)
    : data(data_p), size(size_p) {}

  MaterializedWritePayload(AllocatedData owned_data_p, idx_t size_p)
    : owned_data(std::move(owned_data_p)),
      data(owned_data.get()),
      size(size_p) {}

  void TakeOwnership(std::unique_ptr<AsyncWritePayload> payload_p) {
    payload = std::move(payload_p);
  }

  data_ptr_t Ptr() override { return data; }

  idx_t Size() const override { return size; }

 private:
  std::unique_ptr<AsyncWritePayload> payload;
  AllocatedData owned_data;
  data_ptr_t data;
  idx_t size;
};

ManagedAsyncWriteStreamQueue::ManagedAsyncWriteStreamQueue(
  ClientContext& client_context_p, ManagedAsyncWriteStreamTarget& target_p)
  : client_context(client_context_p), target(target_p) {
  auto local_file = target.IsLocalFile();
  coalesce_threshold = local_file ? AsyncWriteConfig::LOCAL_COALESCE_THRESHOLD
                                  : AsyncWriteConfig::REMOTE_COALESCE_THRESHOLD;
  first_task_schedule_threshold = local_file ? 1 : coalesce_threshold;
  drain_task_byte_budget =
    std::max(AsyncWriteConfig::DRAIN_TASK_BYTE_BUDGET, coalesce_threshold);
  limit_coalesced_write_size = local_file;

  auto async_threads = TaskScheduler::QueryAsyncThreads(client_context);

  write_mode = target.GetWriteMode();
  // Explicit-offset writes let multiple async requests drain one remote write
  // queue concurrently. Sequential writes keep one request active because they
  // use the file handle's shared stream position, and a local file keeps one
  // because its file system serializes the writes to one file: more writers
  // only spin on its lock.
  const auto concurrent =
    write_mode != FileWriteMode::SEQUENTIAL && !local_file;
  if (concurrent) {
    max_active_drain_tasks = std::max<idx_t>(async_threads, 1);
  }

  AsyncWriteTarget& async_target = *this;
  write_queue = std::make_unique<ManagedAsyncWriteQueue>(
    client_context, async_target, target.WritesMayBlock(), concurrent);
}

ManagedAsyncWriteStreamQueue::~ManagedAsyncWriteStreamQueue() {
  absl::MutexLock guard(lock);
#ifdef D_ASSERT_IS_ENABLED
  auto drained = batch_depth == 0 && pending_writes.empty() &&
                 pending_bytes == 0 && submitted_bytes == 0 &&
                 submitted_requests == 0;
  D_ASSERT(closed || drained);
  D_ASSERT(!closed || drained);
#endif
}

bool ManagedAsyncWriteStreamQueue::IsAsync() const {
  return write_queue->IsAsync();
}

bool ManagedAsyncWriteStreamQueue::HasError() {
  if (write_queue->HasError()) {
    return true;
  }
  {
    absl::MutexLock guard(lock);
    if (local_error) {
      return true;
    }
  }
  return false;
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
      if (local_error) {
        local_error->Throw();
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
    write_queue->UpdateMemoryState(
      ManagedAsyncWriteQueue::MemoryUpdateMode::COARSE);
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
  if (local_error) {
    local_error->Throw();
  }
  VerifyOpen();
  batch_depth++;
}

void ManagedAsyncWriteStreamQueue::LeaveBatch() noexcept {
  if (!write_queue->IsAsync()) {
    return;
  }
  absl::MutexLock guard(lock);
  if (batch_depth == 0) {
    return;
  }
  batch_depth--;
}

bool ManagedAsyncWriteStreamQueue::HasOpenBatch() {
  if (!write_queue->IsAsync()) {
    return false;
  }
  absl::MutexLock guard(lock);
  return batch_depth > 0;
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
      FailLocalScheduling(ErrorDataFromExceptionPtr(std::current_exception()));
      RethrowTaskError();
    }

    SDB_IF_FAILURE("async_write_fails_during_handover") {
      const auto others_finished = [&] {
        absl::MutexLock guard(lock);
        return submitted_requests == 1 &&
               (!local_error || write_queue->HasError());
      };
      while (!others_finished()) {
        TaskScheduler::YieldThread();
      }
    }

    auto request_size = request.Size();
    ErrorData adoption_error;
    auto adoption =
      write_queue->TryAdoptAccountedWrite(request, adoption_error);
    if (adoption == ManagedAsyncWriteQueue::AccountedWriteAdoption::REJECTED) {
      FailLocalScheduling(std::move(adoption_error), request_size);
      RethrowTaskError();
    }

    try {
      write_queue->SchedulePendingWrites(
        ManagedAsyncWriteQueue::SchedulePolicy::FORCE);
    } catch (...) {
      FailLocalScheduling(ErrorDataFromExceptionPtr(std::current_exception()));
      RethrowTaskError();
    }
  }
}

idx_t ManagedAsyncWriteStreamQueue::DrainTaskByteBudget() const {
  return std::max(drain_task_byte_budget, coalesce_threshold);
}

idx_t ManagedAsyncWriteStreamQueue::TotalPendingBytes() const {
  return pending_bytes + submitted_bytes;
}

idx_t ManagedAsyncWriteStreamQueue::SelectPendingWriteEnd(
  idx_t start, idx_t& selected_bytes) const {
  D_ASSERT(start < pending_writes.size());
  auto byte_budget = DrainTaskByteBudget();
  selected_bytes = 0;
  idx_t end = start;
  while (end < pending_writes.size()) {
    auto write_size = pending_writes[end].Size();
    if (selected_bytes > 0 && selected_bytes + write_size > byte_budget) {
      break;
    }
    selected_bytes += write_size;
    end++;
    if (selected_bytes >= byte_budget) {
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

idx_t ManagedAsyncWriteStreamQueue::SubmittedByteWindow() const {
  auto task_budget = DrainTaskByteBudget();
  if (task_budget == 0) {
    return std::numeric_limits<idx_t>::max();
  }
  auto max_tasks = std::max<idx_t>(max_active_drain_tasks, 1);
  if (max_tasks > std::numeric_limits<idx_t>::max() / task_budget) {
    return std::numeric_limits<idx_t>::max();
  }
  return max_tasks * task_budget;
}

bool ManagedAsyncWriteStreamQueue::TakePendingWriteRequest(
  AsyncWriteRequest& request, SchedulePolicy policy) {
  AsyncWriteCompletionCallback completion =
    [this](idx_t offset, idx_t size, optional_ptr<const ErrorData> error) {
      CompleteSubmittedWrite(offset, size, error);
    };

  absl::MutexLock guard(lock);
  if (local_error) {
    local_error->Throw();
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
    if (submitted_bytes >= SubmittedByteWindow()) {
      return false;
    }
    if (submitted_requests > 0 && pending_bytes < DrainTaskByteBudget()) {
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
  std::unique_ptr<AsyncWritePayload> payload;
  if (write_mode == FileWriteMode::CONCURRENT_SEQUENTIAL) {
    payload = CreateMaterializedPayload(end, selected_bytes);
  } else {
    std::deque<PendingWrite, irs::TrackedAllocator<PendingWrite>> writes;
    for (idx_t write_idx = 0; write_idx < end; write_idx++) {
      writes.push_back(std::move(pending_writes.front()));
      pending_writes.pop_front();
    }
    payload = CreatePayload(std::move(writes), selected_bytes);
  }
  auto prepared_request =
    AsyncWriteRequest(std::move(payload), write_offset, std::move(completion));
  if (write_mode == FileWriteMode::CONCURRENT_SEQUENTIAL) {
    for (idx_t write_idx = 0; write_idx < end; write_idx++) {
      pending_writes.pop_front();
    }
  }
  D_ASSERT(pending_bytes >= selected_bytes);
  pending_bytes -= selected_bytes;
  submitted_bytes += selected_bytes;
  submitted_requests++;
  request = std::move(prepared_request);
  return true;
}

std::unique_ptr<AsyncWritePayload> ManagedAsyncWriteStreamQueue::CreatePayload(
  std::deque<PendingWrite, irs::TrackedAllocator<PendingWrite>> writes,
  idx_t size) {
  D_ASSERT(!writes.empty());
  auto expected_offset = writes.front().offset;
  for (auto& write : writes) {
    VerifyContiguousWrite(write, expected_offset);
    expected_offset = NextWriteOffset(expected_offset, write.Size());
  }
  if (writes.size() == 1) {
    return std::move(writes.front().payload);
  }
  return std::make_unique<CoalescedWritePayload>(client_context,
                                                 std::move(writes), size);
}

std::unique_ptr<AsyncWritePayload>
ManagedAsyncWriteStreamQueue::CreateMaterializedPayload(idx_t end, idx_t size) {
  D_ASSERT(end > 0);
  D_ASSERT(end <= pending_writes.size());
  auto expected_offset = pending_writes.front().offset;
  for (idx_t write_idx = 0; write_idx < end; write_idx++) {
    auto& write = pending_writes[write_idx];
    VerifyContiguousWrite(write, expected_offset);
    expected_offset = NextWriteOffset(expected_offset, write.Size());
  }

  if (end == 1) {
    auto& write = pending_writes.front();
    auto data = write.payload->Ptr();
    auto result = std::make_unique<MaterializedWritePayload>(data, size);
    result->TakeOwnership(std::move(write.payload));
    return std::move(result);
  }

  auto data = BufferAllocator::Get(client_context).Allocate(size);
  idx_t data_offset = 0;
  for (idx_t write_idx = 0; write_idx < end; write_idx++) {
    auto& write = pending_writes[write_idx];
    auto write_size = write.Size();
    memcpy(data.get() + data_offset, write.payload->Ptr(), write_size);
    data_offset += write_size;
  }
  D_ASSERT(data_offset == size);
  return std::make_unique<MaterializedWritePayload>(std::move(data), size);
}

void ManagedAsyncWriteStreamQueue::CompleteSubmittedWrite(
  idx_t offset, idx_t size, optional_ptr<const ErrorData> error) {
  (void)offset;
  SDB_IF_FAILURE("async_write_fails_during_handover") {
    const auto last_taken = [&] {
      absl::MutexLock guard(lock);
      return submitted_requests == 1;
    };
    while (error && last_taken()) {
      TaskScheduler::YieldThread();
    }
  }
  bool refill = false;
  auto refill_policy = SchedulePolicy::THRESHOLD;
  idx_t discarded_bytes = 0;
  {
    absl::MutexLock guard(lock);
    D_ASSERT(submitted_requests > 0);
    submitted_requests--;
    D_ASSERT(submitted_bytes >= size);
    submitted_bytes -= size;
    if (error && !closed && !local_error) {
      discarded_bytes = LatchError(std::make_shared<ErrorData>(*error));
    }
    refill = !error && !closed && !local_error && batch_depth == 0 &&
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

idx_t ManagedAsyncWriteStreamQueue::LatchError(
  std::shared_ptr<const ErrorData> error) {
  D_ASSERT(!local_error);
  auto discarded_bytes = pending_bytes;
  pending_writes.clear();
  pending_bytes = 0;
  batch_depth = 0;
  force_completion_refill = false;
  local_error = std::move(error);
  return discarded_bytes;
}

void ManagedAsyncWriteStreamQueue::FailLocalScheduling(ErrorData error,
                                                       idx_t unaccepted_size) {
  auto new_error = std::make_shared<ErrorData>(std::move(error));
  auto discarded_bytes = unaccepted_size;
  {
    absl::MutexLock guard(lock);
    if (unaccepted_size > 0) {
      D_ASSERT(submitted_requests > 0);
      submitted_requests--;
      D_ASSERT(submitted_bytes >= unaccepted_size);
      submitted_bytes -= unaccepted_size;
    }
    if (!local_error) {
      discarded_bytes += LatchError(std::move(new_error));
    }
  }
  write_queue->DiscardExternalPendingBytes(discarded_bytes);
}

std::shared_ptr<const ErrorData> ManagedAsyncWriteStreamQueue::GetLocalError()
  const {
  return local_error;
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
  write_queue->UpdateMemoryState(
    ManagedAsyncWriteQueue::MemoryUpdateMode::FORCE);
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
  bool already_closed;
  {
    absl::MutexLock guard(lock);
    already_closed = closed;
  }
  if (already_closed) {
    RethrowTaskError();
    return;
  }
  if (!write_queue->IsAsync()) {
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
    write_queue->UpdateMemoryState(
      ManagedAsyncWriteQueue::MemoryUpdateMode::FORCE);
    while (true) {
      if (!write_queue->HasError()) {
        SchedulePendingWritesInternal(SchedulePolicy::FORCE);
      }
      write_queue->WaitAll();
      absl::MutexLock guard(lock);
      if (pending_writes.empty() && pending_bytes == 0 &&
          submitted_bytes == 0 && submitted_requests == 0) {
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
  if (batch_depth != 0 || !pending_writes.empty() || pending_bytes != 0 ||
      submitted_bytes != 0 || submitted_requests != 0) {
    throw InternalException(
      "ManagedAsyncWriteStreamQueue still owns registered writes");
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

    discarded_bytes = pending_bytes;
    pending_writes.clear();
    pending_bytes = 0;
    batch_depth = 0;
    closed = true;
  }
  write_queue->DiscardExternalPendingBytes(discarded_bytes);
}

void ManagedAsyncWriteStreamQueue::Close() {
  bool already_closed;
  {
    absl::MutexLock guard(lock);
    already_closed = closed;
  }
  if (already_closed) {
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
  std::shared_ptr<const ErrorData> local_error_ref;
  {
    absl::MutexLock guard(lock);
    if (closed) {
      return;
    }
    closed = true;
    discarded_bytes = pending_bytes;
    pending_writes.clear();
    pending_bytes = 0;
    batch_depth = 0;
    force_completion_refill = false;
    local_error_ref = local_error;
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
  if (local_error_ref) {
    local_error_ref->Throw();
  }
  if (error) {
    std::rethrow_exception(error);
  }
}

void ManagedAsyncWriteStreamQueue::ResetNextOffset(idx_t offset) {
  RethrowTaskError();
  absl::MutexLock guard(lock);
  if (local_error) {
    local_error->Throw();
  }
  VerifyOpen();
  VerifyDrained();
  next_registration_offset = offset;
}

void ManagedAsyncWriteStreamQueue::ReleaseMemoryReservation() {
  write_queue->ReleaseMemoryReservation();
}

void ManagedAsyncWriteStreamQueue::RethrowTaskError() {
  std::shared_ptr<const ErrorData> error;
  {
    absl::MutexLock guard(lock);
    error = GetLocalError();
  }
  if (error) {
    error->Throw();
  }
  write_queue->RethrowTaskError();
}

idx_t ManagedAsyncWriteStreamQueue::ValidateRegistrationOffset(
  idx_t offset, idx_t write_size) const {
  if (offset != next_registration_offset) {
    throw InternalException(
      "ManagedAsyncWriteStreamQueue only supports contiguous writes: expected "
      "offset %llu, got %llu",
      next_registration_offset, offset);
  }
  return NextWriteOffset(offset, write_size);
}

void ManagedAsyncWriteStreamQueue::VerifyOpen() const {
  if (closed) {
    throw InternalException("Cannot use closed ManagedAsyncWriteStreamQueue");
  }
}

void ManagedAsyncWriteStreamQueue::VerifyContiguousWrite(
  const PendingWrite& write, idx_t expected_offset) const {
  if (write.offset != expected_offset) {
    throw InternalException(
      "ManagedAsyncWriteStreamQueue only supports contiguous writes: expected "
      "offset %llu, got %llu",
      expected_offset, write.offset);
  }
}

idx_t ManagedAsyncWriteStreamQueue::NextWriteOffset(idx_t offset,
                                                    idx_t write_size) const {
  if (write_size > std::numeric_limits<idx_t>::max() - offset) {
    throw InternalException(
      "ManagedAsyncWriteStreamQueue write offset overflow");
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
  } else {
    target.Write(buffer, size);
  }
}

}  // namespace duckdb
