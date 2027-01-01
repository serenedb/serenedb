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

#include <algorithm>
#include <span>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/query_context.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

struct FileRead {
  data_ptr_t target;
  idx_t size;
  idx_t location;
};

template<typename Visit>
void SplitRead(const FileRead& read, idx_t most, Visit&& visit) {
  for (idx_t done = 0; done < read.size; done += most) {
    visit(FileRead{read.target + done, std::min(most, read.size - done),
                   read.location + done});
  }
}

void ReadFileAt(FileHandle& handle, const FileRead& read,
                QueryContext context = QueryContext());
void ScheduleFileReads(TaskExecutor& executor, FileHandle& handle,
                       std::span<const FileRead> reads,
                       QueryContext context = QueryContext());
void ReadConcurrently(TaskScheduler& scheduler, FileHandle& handle,
                      std::span<const FileRead> reads,
                      QueryContext context = QueryContext());

}  // namespace duckdb
