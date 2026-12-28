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

#include "server/formats/rows/remote.hpp"

#include "iresearch/io/files/concurrent_read.hpp"

namespace duckdb {
namespace {

class RemoteRowCursor final : public RowSourceCursor {
 public:
  explicit RemoteRowCursor(const ReadAheadFile& file) : ahead(file) {}

  idx_t Read(char* data, idx_t count, idx_t offset) final {
    return ahead.Read(data, count, offset);
  }
  void Expect(idx_t begin, idx_t end) final { ahead.Expect(begin, end); }

 private:
  ReadAhead ahead;
};

}  // namespace

RemoteRowSource::RemoteRowSource(FileHandle& handle, idx_t size,
                                 Allocator& allocator, TaskScheduler& scheduler,
                                 QueryContext context)
  : file(handle, size, allocator, scheduler, context) {}

idx_t RemoteRowSource::Read(char* data, idx_t count, idx_t offset) const {
  const idx_t available =
    offset < file.size ? std::min(count, file.size - offset) : 0;
  if (available > 0) {
    ReadFileAt(file.handle, FileRead{data_ptr_cast(data), available, offset},
               file.context);
  }
  return available;
}

std::unique_ptr<RowSourceCursor> RemoteRowSource::Cursor() {
  return std::make_unique<RemoteRowCursor>(file);
}

}  // namespace duckdb
