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

#include "iresearch/io/files/handle_file_writer.hpp"

#include <utility>

#include "iresearch/io/files/write_mode.hpp"

namespace duckdb {

HandleFileWriter::HandleFileWriter(std::unique_ptr<FileHandle> handle_p,
                                   QueryContext context_p, bool sequential_p)
  : owned(std::move(handle_p)),
    handle(owned),
    context(context_p),
    sequential(sequential_p),
    direct(true),
    buffer(std::make_unique_for_overwrite<data_t[]>(BUFFER_SIZE)) {}

HandleFileWriter::HandleFileWriter(FileHandle& handle_p)
  : handle(handle_p),
    sequential(false),
    direct(handle_p.GetWriteMode() != FileWriteMode::CONCURRENT_SEQUENTIAL),
    buffer(std::make_unique_for_overwrite<data_t[]>(BUFFER_SIZE)) {}

HandleFileWriter::~HandleFileWriter() { HandleFileWriter::Abort(); }

void HandleFileWriter::Write(const_data_ptr_t data, idx_t nr_bytes) {
  D_ASSERT(handle);
  const auto bytes =
    const_cast<data_ptr_t>(data);  // NOLINT: wrong API in Write
  if (sequential) {
    handle->Write(context, bytes, nr_bytes);
    return;
  }
  handle->Write(context, bytes, nr_bytes, written);
  written += nr_bytes;
  unhinted += nr_bytes;
  if (unhinted < WRITEBACK_HINT_SIZE) {
    return;
  }
  const auto hinted = unhinted;
  unhinted = 0;
  handle->HintWriteback(written - hinted, hinted);
}

FileWriteWindow HandleFileWriter::Window() {
  return {buffer.get(), BUFFER_SIZE};
}

bool HandleFileWriter::Append(const_data_ptr_t data, idx_t nr_bytes) {
  if (!direct) {
    return false;
  }
  Write(data, nr_bytes);
  return true;
}

std::string HandleFileWriter::Close() {
  if (!handle) {
    return {};
  }
  if (unhinted != 0) {
    handle->HintWriteback(written - unhinted, unhinted);
  }
  if (owned) {
    owned->Close();
    owned.reset();
  }
  handle = nullptr;
  return {};
}

void HandleFileWriter::Abort() noexcept {
  handle = nullptr;
  if (!owned) {
    return;
  }
  if (!sequential) {
    owned->AbortWriteQuietly();
  }
  owned.reset();
}

}  // namespace duckdb
