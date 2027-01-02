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

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/query_context.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"

namespace duckdb {

//! The writer of a file whose filesystem takes its bytes through a handle only,
//! from start to end: its window is a buffer it writes to the file a buffer at
//! a time, and bytes of the caller's go to the file as they are, except to an
//! upload whose handle stays its owner's: it sends those before the write
//! returns, but the ones it copies in the background. A file written at the
//! writer's own offsets is hinted to start writing back every
//! WRITEBACK_HINT_SIZE bytes and at its close
class HandleFileWriter final : public FileWriter {
 public:
  static constexpr idx_t BUFFER_SIZE = 64ULL * 1024;
  static constexpr idx_t WRITEBACK_HINT_SIZE = 8ULL * 1024 * 1024;

  //! With [sequential] the bytes go to the handle's own position: for a handle
  //! that appends, cannot seek or gets truncated, whose bytes land at offsets
  //! only the handle knows, so no writeback is hinted, and the file is not the
  //! writer's to drop: one destroyed before it closes leaves the bytes it
  //! wrote. [context] gets the written bytes in its I/O metrics
  explicit HandleFileWriter(std::unique_ptr<FileHandle> handle,
                            QueryContext context = QueryContext(),
                            bool sequential = false);
  explicit HandleFileWriter(FileHandle& handle);
  ~HandleFileWriter() override;

  FileHandle& Handle() { return *handle; }

  FileWriteWindow Window() override;
  void Commit(idx_t nr_bytes, uint32_t crc32c) override {
    Write(buffer.get(), nr_bytes);
  }
  bool Append(const_data_ptr_t data, idx_t nr_bytes) override;
  std::string Close() override;
  void Abort() noexcept override;

 private:
  //! Writes [nr_bytes] bytes, the buffer's or the caller's, after the ones
  //! written before
  void Write(const_data_ptr_t data, idx_t nr_bytes);

 private:
  std::unique_ptr<FileHandle> owned;
  optional_ptr<FileHandle> handle;
  QueryContext context;
  const bool sequential;
  const bool direct;
  const std::unique_ptr<data_t[]> buffer;
  idx_t written = 0;
  idx_t unhinted = 0;
};

}  // namespace duckdb
