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

#include <memory>

#include "iresearch/io/cache/caching_file_system.hpp"
#include "iresearch/io/cache/read_ahead_window.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/query_context.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"

namespace duckdb {

struct ReadAheadFile {
  ReadAheadFile(FileHandle& handle, idx_t size, Allocator& allocator,
                TaskScheduler& scheduler,
                QueryContext context = QueryContext());

  FileHandle& handle;
  const idx_t size;
  Allocator& allocator;
  TaskScheduler& scheduler;
  QueryContext context;
  optional_ptr<CachingFileHandle> cached;
};

class ReadAhead {
 public:
  static constexpr idx_t FIRST_BATCH_BYTES = idx_t(1) << 20;
  static constexpr idx_t MAX_BATCH_BYTES = idx_t(1) << 27;
  static constexpr idx_t CHUNK_BYTES = idx_t(1) << 22;

  explicit ReadAhead(const ReadAheadFile& file_p) : file(file_p) {
    window.Arm(0, file.size, FIRST_BATCH_BYTES);
  }
  ~ReadAhead();
  ReadAhead(const ReadAhead&) = delete;
  ReadAhead& operator=(const ReadAhead&) = delete;

  idx_t Read(char* data, idx_t count, idx_t offset);
  void Expect(idx_t begin, idx_t end);

 private:
  struct Batch {
    idx_t begin = 0;
    idx_t end = 0;
    AllocatedData data;
    std::unique_ptr<TaskExecutor> executor;
    bool cached = false;
  };

  static bool Contains(const Batch& batch, idx_t position) {
    return position >= batch.begin && position < batch.end;
  }
  void Launch(Batch& batch, idx_t begin, idx_t wanted_end);
  static void Await(Batch& batch);
  static void Discard(Batch& batch);
  void Advance(idx_t position, idx_t wanted_end);

  const ReadAheadFile& file;
  ReadAheadWindow<> window;
  idx_t launched_batches = 0;
  Batch current;
  Batch next;
};

}  // namespace duckdb
