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

#include <absl/synchronization/mutex.h>

#include <optional>

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/common.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/formats/arrow_ipc.hpp"
#include "iresearch/formats/block_codecs.hpp"

namespace duckdb {

class ClientContext;
class TaskExecutor;

namespace ext_arrow {

//! How the bodies of RecordBatch messages are compressed when writing Arrow IPC
struct ArrowIpcCompressionOptions {
  ArrowIpcCodec type = ArrowIpcCodec::NONE;
  std::optional<int64_t> level;

  static ArrowIpcCompressionOptions Parse(optional_ptr<const Value> compression,
                                          optional_ptr<const Value> level);
  static ArrowIpcCompressionOptions Parse(
    const identifier_map_t<std::vector<Value>>& options);
};

//! A buffer as a compressed body stores it: its uncompressed length (-1 when
//! kept uncompressed), then its bytes
struct ArrowIpcCompressedBuffer {
  AllocatedData data;
  idx_t size = 0;
};

//! Compresses the buffers of record batches, large ones on the client's threads
class ArrowIpcBodyCompressor {
 public:
  ArrowIpcBodyCompressor(optional_ptr<ClientContext> context,
                         Allocator& allocator,
                         const ArrowIpcCompressionOptions& options);
  ~ArrowIpcBodyCompressor();

  //! Compresses src into dst, which is filled once Wait returns
  void Add(const_data_ptr_t src, idx_t size, ArrowIpcCompressedBuffer& dst);
  void Wait();

 private:
  void Compress(BlockCompressor& compressor, const_data_ptr_t src, idx_t size,
                ArrowIpcCompressedBuffer& dst);

  optional_ptr<ClientContext> context;
  Allocator& allocator;
  BlockCompressorPool pool;
  BlockCompressor local;
  std::unique_ptr<TaskExecutor> executor;
};

}  // namespace ext_arrow
}  // namespace duckdb
