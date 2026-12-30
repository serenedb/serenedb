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

#include "server/formats/arrow/ipc/codecs.hpp"

#include <cstring>

#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/binder_exception.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/formats/copy/options.hpp"

namespace duckdb {
namespace ext_arrow {
namespace {

ArrowIpcCompressionOptions FromCompression(const CopyCompression& compression) {
  ArrowIpcCompressionOptions result;
  if (compression.block) {
    result.type = *compression.block == BlockCodec::ZSTD
                    ? ArrowIpcCodec::ZSTD
                    : ArrowIpcCodec::LZ4_FRAME;
  }
  result.level = compression.level;
  return result;
}

constexpr idx_t kParallelCompressBytes = 256 * 1024;

}  // namespace

ArrowIpcCompressionOptions ArrowIpcCompressionOptions::Parse(
  optional_ptr<const Value> compression, optional_ptr<const Value> level) {
  return FromCompression(ParseCompressionOptions(
    compression, level, {BlockCodec::LZ4_FRAME, BlockCodec::ZSTD}, std::nullopt,
    "Arrow IPC"));
}

ArrowIpcCompressionOptions ArrowIpcCompressionOptions::Parse(
  const identifier_map_t<std::vector<Value>>& options) {
  return FromCompression(
    ParseCompressionOptions(options, {BlockCodec::LZ4_FRAME, BlockCodec::ZSTD},
                            std::nullopt, "Arrow IPC"));
}

ArrowIpcBodyCompressor::ArrowIpcBodyCompressor(
  optional_ptr<ClientContext> context, Allocator& allocator,
  const ArrowIpcCompressionOptions& options)
  : context(context),
    allocator(allocator),
    pool(ArrowIpcBlockCodec(options.type),
         BlockCompressor::CheckLevel(ArrowIpcBlockCodec(options.type),
                                     options.level)),
    local(pool.Codec(), pool.Level()) {}

ArrowIpcBodyCompressor::~ArrowIpcBodyCompressor() {
  if (executor) {
    executor->Join();
  }
}

void ArrowIpcBodyCompressor::Add(const_data_ptr_t src, idx_t size,
                                 ArrowIpcCompressedBuffer& dst) {
  if (!context || size < kParallelCompressBytes) {
    Compress(local, src, size, dst);
    return;
  }
  if (!executor) {
    executor = std::make_unique<TaskExecutor>(*context);
  }
  executor->ScheduleTask(
    [this, src, size, &dst] {
      auto compressor = pool.Take();
      Compress(*compressor, src, size, dst);
    },
    "ArrowCompressTask");
}

void ArrowIpcBodyCompressor::Wait() {
  if (!executor) {
    return;
  }
  auto running = std::move(executor);
  running->WorkOnTasks();
}

void ArrowIpcBodyCompressor::Compress(BlockCompressor& compressor,
                                      const_data_ptr_t src, idx_t size,
                                      ArrowIpcCompressedBuffer& dst) {
  const auto bound = std::max(compressor.MaxCompressedSize(size), size);
  dst.data = allocator.Allocate(sizeof(int64_t) + bound);
  const auto stored = compressor.CompressOrStore(
    src, size, dst.data.get() + sizeof(int64_t), bound);
  const int64_t prefix = stored < size ? NumericCast<int64_t>(size) : -1;
  dst.size = sizeof(int64_t) + stored;
  memcpy(dst.data.get(), &prefix, sizeof(prefix));
}

}  // namespace ext_arrow
}  // namespace duckdb
