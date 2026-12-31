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
#include <string>

#include "iresearch/io/files/async_write_queue.hpp"
#include "iresearch/io/files/file_system.hpp"

namespace duckdb {

class AsyncFileWriter {
 public:
  AsyncFileWriter(ClientContext& context, FileSystem& fs,
                  const std::string& path, const FileOpenFlags& flags,
                  bool local_in_place);
  ~AsyncFileWriter();
  AsyncFileWriter(const AsyncFileWriter&) = delete;
  AsyncFileWriter& operator=(const AsyncFileWriter&) = delete;

  std::unique_ptr<AsyncWritePayload> Copy(const_data_ptr_t data,
                                          idx_t size) const;
  void WriteData(const_data_ptr_t data, idx_t size);
  void WriteData(std::unique_ptr<AsyncWritePayload> payload);
  void ApplyBackpressure();
  void Overwrite(const_data_ptr_t data, idx_t size, idx_t offset);
  bool OverwritesInPlace();
  idx_t GetPhysicalFileSize();
  void Close();

 private:
  class CopiedBytes;

  void Stage(const_data_ptr_t data, idx_t size);
  void WriteStaged();
  void WaitAll();
  void Abort() noexcept;

  ClientContext& context;
  std::unique_ptr<FileHandle> file;
  std::unique_ptr<AsyncWriteQueue> queue;
  std::unique_ptr<CopiedBytes> staged;
  idx_t total_written = 0;
};

}  // namespace duckdb
