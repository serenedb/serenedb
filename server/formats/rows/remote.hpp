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

#include <span>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/runtime/query_context.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "server/formats/rows/ranges.hpp"

namespace duckdb {

struct CachingFileHandle;

struct FileRead {
  data_ptr_t target;
  idx_t size;
  idx_t location;
};

void ReadFileAt(FileHandle& handle, const FileRead& read,
                QueryContext context = QueryContext());
void ScheduleFileReads(TaskExecutor& executor, FileHandle& handle,
                       std::span<const FileRead> reads,
                       QueryContext context = QueryContext());
void ReadConcurrently(TaskScheduler& scheduler, FileHandle& handle,
                      std::span<const FileRead> reads,
                      QueryContext context = QueryContext());

class RemoteRowSource : public RowSource {
 public:
  static constexpr idx_t FIRST_BATCH_BYTES = idx_t(1) << 20;
  static constexpr idx_t MAX_BATCH_BYTES = idx_t(1) << 27;
  static constexpr idx_t CHUNK_BYTES = idx_t(1) << 22;

  RemoteRowSource(FileHandle& handle, idx_t size, Allocator& allocator,
                  TaskScheduler& scheduler,
                  QueryContext context = QueryContext());

  idx_t Read(char* data, idx_t count, idx_t offset) const override;
  std::unique_ptr<RowSourceCursor> Cursor() override;
  optional_idx End() const override { return size; }

 public:
  FileHandle& handle;
  const idx_t size;
  Allocator& allocator;
  TaskScheduler& scheduler;
  QueryContext context;
  optional_ptr<CachingFileHandle> cached;
};

class RemoteRowCursor : public RowSourceCursor {
 public:
  explicit RemoteRowCursor(const RemoteRowSource& source);
  ~RemoteRowCursor() override;
  RemoteRowCursor(const RemoteRowCursor&) = delete;
  RemoteRowCursor& operator=(const RemoteRowCursor&) = delete;

  idx_t Read(char* data, idx_t count, idx_t offset) override;
  void Expect(idx_t begin, idx_t end) override;

 private:
  struct Batch {
    idx_t begin = 0;
    idx_t end = 0;
    AllocatedData data;
    std::unique_ptr<TaskExecutor> executor;
    bool cached = false;
  };

  static bool Contains(const Batch& batch, idx_t position);
  void Launch(Batch& batch, idx_t begin, idx_t wanted_end);
  static void Await(Batch& batch);
  static void Discard(Batch& batch);
  void Advance(idx_t position, idx_t wanted_end);

  const RemoteRowSource& source;
  idx_t next_batch_size = RemoteRowSource::FIRST_BATCH_BYTES;
  idx_t launched_batches = 0;
  idx_t stop;
  Batch current;
  Batch next;
};

}  // namespace duckdb
