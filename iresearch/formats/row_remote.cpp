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

#include "iresearch/formats/row_remote.hpp"

#include <cstring>

#include "iresearch/storage/external_file_cache/caching_file_system_wrapper.hpp"

namespace duckdb {
namespace {

constexpr idx_t MAX_READ_BYTES = idx_t(1) << 30;

class FileReadTask : public BaseExecutorTask {
 public:
  FileReadTask(TaskExecutor& executor, FileHandle& handle_p,
               const FileRead& read_p, QueryContext context_p)
    : BaseExecutorTask(executor),
      handle(handle_p),
      read(read_p),
      context(context_p) {}

  void ExecuteTask() override { ReadFileAt(handle, read, context); }

 private:
  FileHandle& handle;
  FileRead read;
  QueryContext context;
};

}  // namespace

void ReadFileAt(FileHandle& handle, const FileRead& read,
                QueryContext context) {
  for (idx_t done = 0; done < read.size; done += MAX_READ_BYTES) {
    const auto size = std::min<idx_t>(MAX_READ_BYTES, read.size - done);
    handle.Read(context, read.target + done, size, read.location + done);
  }
}

void ScheduleFileReads(TaskExecutor& executor, FileHandle& handle,
                       const std::vector<FileRead>& reads,
                       QueryContext context) {
  for (const auto& read : reads) {
    executor.ScheduleTask(
      std::make_unique<FileReadTask>(executor, handle, read, context));
  }
}

void ReadConcurrently(TaskScheduler& scheduler, FileHandle& handle,
                      const std::vector<FileRead>& reads,
                      QueryContext context) {
  TaskExecutor executor(scheduler, TaskScheduler::CurrentAccount(),
                        TaskSchedulerType::ASYNC);
  ScheduleFileReads(executor, handle, reads, context);
  executor.WorkOnTasks();
}

RemoteRowSource::RemoteRowSource(FileHandle& handle_p, idx_t size_p,
                                 Allocator& allocator_p,
                                 TaskScheduler& scheduler_p,
                                 QueryContext context_p)
  : handle(handle_p),
    size(size_p),
    allocator(allocator_p),
    scheduler(scheduler_p),
    context(context_p),
    cached(CachingFileSystemWrapper::CachingHandle(handle_p)) {
  if (cached && !cached->CacheAllowed()) {
    cached = nullptr;
  }
}

idx_t RemoteRowSource::Read(char* data, idx_t count, idx_t offset) const {
  const idx_t available = offset < size ? std::min(count, size - offset) : 0;
  if (available > 0) {
    ReadFileAt(handle, FileRead{data_ptr_cast(data), available, offset},
               context);
  }
  return available;
}

std::unique_ptr<RowSourceCursor> RemoteRowSource::Cursor() {
  return std::make_unique<RemoteRowCursor>(*this);
}

RemoteRowCursor::RemoteRowCursor(const RemoteRowSource& source_p)
  : source(source_p), stop(source_p.size) {}

RemoteRowCursor::~RemoteRowCursor() {
  Discard(current);
  Discard(next);
}

bool RemoteRowCursor::Contains(const Batch& batch, idx_t position) {
  return position >= batch.begin && position < batch.end;
}

void RemoteRowCursor::Launch(Batch& batch, idx_t begin, idx_t wanted_end) {
  const idx_t limit =
    begin < stop
      ? stop
      : std::min(begin + RemoteRowSource::FIRST_BATCH_BYTES, source.size);
  batch.begin = begin;
  batch.end =
    std::min(std::max(begin + std::min<idx_t>(next_batch_size, limit - begin),
                      wanted_end),
             source.size);
  next_batch_size =
    std::min<idx_t>(next_batch_size * 2, RemoteRowSource::MAX_BATCH_BYTES);
  if (source.cached && source.cached.get_mutable()->ReadAhead(
                         batch.end - batch.begin, batch.begin)) {
    batch.cached = true;
    launched_batches++;
    return;
  }
  batch.data = source.allocator.Allocate(batch.end - batch.begin);
  std::vector<FileRead> chunks;
  for (idx_t chunk = batch.begin; chunk < batch.end;
       chunk += RemoteRowSource::CHUNK_BYTES) {
    const auto size =
      std::min<idx_t>(RemoteRowSource::CHUNK_BYTES, batch.end - chunk);
    chunks.push_back(
      FileRead{batch.data.get() + (chunk - batch.begin), size, chunk});
  }
  batch.executor = std::make_unique<TaskExecutor>(
    source.scheduler, TaskScheduler::CurrentAccount(),
    TaskSchedulerType::ASYNC);
  ScheduleFileReads(*batch.executor, source.handle, chunks, source.context);
  launched_batches++;
}

void RemoteRowCursor::Await(Batch& batch) {
  if (batch.executor) {
    auto executor = std::move(batch.executor);
    executor->WorkOnTasks();
  }
}

void RemoteRowCursor::Discard(Batch& batch) {
  if (batch.executor) {
    auto executor = std::move(batch.executor);
    executor->CancelAndDrain();
  }
  batch = Batch();
}

void RemoteRowCursor::Advance(idx_t position, idx_t wanted_end) {
  if (Contains(next, position)) {
    Await(next);
    std::swap(current, next);
    Discard(next);
  } else {
    Discard(current);
    Discard(next);
    Launch(current, position, wanted_end);
    Await(current);
  }
  if (current.end < stop && launched_batches > 1) {
    Launch(next, current.end, 0);
  }
}

void RemoteRowCursor::Expect(idx_t begin, idx_t end) {
  stop = std::min(std::max(end, begin), source.size);
  if (next.end > next.begin && (next.end <= begin || next.begin >= stop)) {
    Discard(next);
  }
  if (current.end > current.begin &&
      (current.end <= begin || current.begin >= stop)) {
    Discard(current);
  }
}

idx_t RemoteRowCursor::Read(char* out, idx_t count, idx_t offset) {
  if (offset >= source.size) {
    return 0;
  }
  count = std::min(count, source.size - offset);
  idx_t done = 0;
  while (done < count) {
    const idx_t position = offset + done;
    if (!Contains(current, position)) {
      Advance(position, offset + count);
    }
    const idx_t available = std::min(current.end - position, count - done);
    if (current.cached) {
      source.cached.get_mutable()
        ->Read(available, position)
        .CopyTo(data_ptr_cast(out + done), available);
    } else {
      memcpy(out + done, current.data.get() + (position - current.begin),
             available);
    }
    done += available;
  }
  return count;
}

}  // namespace duckdb
