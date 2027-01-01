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

#include "iresearch/io/cache/read_ahead.hpp"
#include "server/formats/rows/ranges.hpp"

namespace duckdb {

class RemoteRowSource final : public RowSource {
 public:
  RemoteRowSource(FileHandle& handle, idx_t size, Allocator& allocator,
                  TaskScheduler& scheduler,
                  QueryContext context = QueryContext())
    : file(handle, size, allocator, scheduler, context) {}

  idx_t Read(char* data, idx_t count, idx_t offset) const final;
  std::unique_ptr<RowSourceCursor> Cursor() final;
  optional_idx End() const final { return file.size; }

 private:
  const ReadAheadFile file;
};

}  // namespace duckdb
