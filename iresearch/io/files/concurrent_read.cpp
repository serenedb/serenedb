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

#include "iresearch/io/files/concurrent_read.hpp"

#include <algorithm>
#include <memory>

namespace duckdb {
namespace {

constexpr idx_t MAX_READ_BYTES = idx_t(1) << 30;

}  // namespace

void ReadFileAt(FileHandle& handle, const FileRead& read,
                QueryContext context) {
  for (idx_t done = 0; done < read.size; done += MAX_READ_BYTES) {
    const auto size = std::min<idx_t>(MAX_READ_BYTES, read.size - done);
    handle.Read(context, read.target + done, size, read.location + done);
  }
}

void ScheduleFileReads(TaskExecutor& executor, FileHandle& handle,
                       std::span<const FileRead> reads, QueryContext context) {
  for (const auto& read : reads) {
    executor.ScheduleTask(
      [&handle, read, context] { ReadFileAt(handle, read, context); },
      "FileReadTask");
  }
}

void ReadConcurrently(TaskScheduler& scheduler, FileHandle& handle,
                      std::span<const FileRead> reads, QueryContext context) {
  TaskExecutor executor(scheduler, TaskScheduler::CurrentAccount(),
                        TaskSchedulerType::ASYNC);
  ScheduleFileReads(executor, handle, reads, context);
  executor.WorkOnTasks();
}

}  // namespace duckdb
