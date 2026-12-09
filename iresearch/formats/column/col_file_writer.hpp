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

#include <absl/base/thread_annotations.h>
#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/buffered_file_writer.hpp>
#include <exception>
#include <memory>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/types.hpp"
#include "iresearch/utils/object_pool.hpp"

namespace irs {

class ColFileWriter final {
 public:
  static constexpr size_t kChunkSize = size_t{64} << 10;
  static constexpr size_t kMaxQueued = size_t{64} << 20;

  using Output = std::unique_ptr<duckdb::BufferedFileWriter>;

  explicit ColFileWriter(Output out);

  uint64_t Append(std::string_view bytes);

  uint64_t AppendAligned(std::span<const std::string_view> parts);

  uint64_t AppendString(std::string_view string);

  struct Finished {
    Output out;
    uint32_t footer = 0;
  };

  Finished Finish(absl::FunctionRef<void(duckdb::BinarySerializer&)> footer);

 private:
  struct Buffer {
    using ptr = std::unique_ptr<Buffer>;

    static ptr make() { return std::make_unique_for_overwrite<Buffer>(); }

    std::array<byte_type, kChunkSize> bytes;
  };

  using Pool = UnboundedObjectPool<Buffer>;

  struct Chunk {
    Pool::ptr data;
    uint32_t copying = 0;
  };

  uint64_t Write(uint64_t alignment, std::span<const std::string_view> parts);
  void TakeReady(std::vector<Chunk>& batch)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  void Fail(std::exception_ptr error) noexcept;
  void ThrowIfFailed() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  bool HasRoom() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  bool Idle() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  bool Settled() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);

  Output _out;
  Pool _pool{1};
  absl::Mutex _mutex;
  uint64_t _base ABSL_GUARDED_BY(_mutex);
  uint64_t _end ABSL_GUARDED_BY(_mutex);
  size_t _queued ABSL_GUARDED_BY(_mutex) = 0;
  size_t _copying ABSL_GUARDED_BY(_mutex) = 0;
  bool _writing ABSL_GUARDED_BY(_mutex) = false;
  std::exception_ptr _error ABSL_GUARDED_BY(_mutex);
  std::deque<Chunk> _chunks ABSL_GUARDED_BY(_mutex);
};

}  // namespace irs
