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

#include "iresearch/io/cache/read_ahead.hpp"

#include <cstring>
#include <vector>

#include "iresearch/io/cache/caching_file_system_wrapper.hpp"
#include "iresearch/io/files/concurrent_read.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace duckdb {

ReadAheadFile::ReadAheadFile(FileHandle& handle_p, idx_t size_p,
                             Allocator& allocator_p, TaskScheduler& scheduler_p,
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

ReadAhead::ReadAhead(const ReadAheadFile& file_p)
  : file(file_p), stop(file_p.size) {}

ReadAhead::~ReadAhead() {
  Discard(current);
  Discard(next);
}

bool ReadAhead::Contains(const Batch& batch, idx_t position) {
  return position >= batch.begin && position < batch.end;
}

void ReadAhead::Launch(Batch& batch, idx_t begin, idx_t wanted_end) {
  const idx_t limit =
    begin < stop ? stop : std::min(begin + FIRST_BATCH_BYTES, file.size);
  batch.begin = begin;
  batch.end =
    std::min(std::max(begin + std::min<idx_t>(next_batch_size, limit - begin),
                      wanted_end),
             file.size);
  next_batch_size = std::min<idx_t>(next_batch_size * 2, MAX_BATCH_BYTES);
  if (file.cached && file.cached.get_mutable()->ReadAhead(
                       batch.end - batch.begin, batch.begin)) {
    batch.cached = true;
    launched_batches++;
    return;
  }
  batch.data = file.allocator.Allocate(batch.end - batch.begin);
  irs::TrackedVector<FileRead> chunks;
  for (idx_t chunk = batch.begin; chunk < batch.end; chunk += CHUNK_BYTES) {
    const auto size = std::min<idx_t>(CHUNK_BYTES, batch.end - chunk);
    chunks.push_back(
      FileRead{batch.data.get() + (chunk - batch.begin), size, chunk});
  }
  batch.executor = std::make_unique<TaskExecutor>(
    file.scheduler, TaskScheduler::CurrentAccount(), TaskSchedulerType::ASYNC);
  ScheduleFileReads(*batch.executor, file.handle, chunks, file.context);
  launched_batches++;
}

void ReadAhead::Await(Batch& batch) {
  if (batch.executor) {
    auto executor = std::move(batch.executor);
    executor->WorkOnTasks();
  }
}

void ReadAhead::Discard(Batch& batch) {
  if (batch.executor) {
    auto executor = std::move(batch.executor);
    executor->CancelAndDrain();
  }
  batch = Batch();
}

void ReadAhead::Advance(idx_t position, idx_t wanted_end) {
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

void ReadAhead::Expect(idx_t begin, idx_t end) {
  stop = std::min(std::max(end, begin), file.size);
  if (next.end > next.begin && (next.end <= begin || next.begin >= stop)) {
    Discard(next);
  }
  if (current.end > current.begin &&
      (current.end <= begin || current.begin >= stop)) {
    Discard(current);
  }
}

idx_t ReadAhead::Read(char* out, idx_t count, idx_t offset) {
  if (offset >= file.size) {
    return 0;
  }
  count = std::min(count, file.size - offset);
  idx_t done = 0;
  while (done < count) {
    const idx_t position = offset + done;
    if (!Contains(current, position)) {
      Advance(position, offset + count);
    }
    const idx_t available = std::min(current.end - position, count - done);
    if (current.cached) {
      file.cached.get_mutable()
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
