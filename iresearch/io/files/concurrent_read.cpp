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
                       std::span<const FileRead> reads, QueryContext context) {
  for (const auto& read : reads) {
    executor.ScheduleTask(
      std::make_unique<FileReadTask>(executor, handle, read, context));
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
