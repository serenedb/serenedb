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
#include <absl/functional/any_invocable.h>
#include <absl/synchronization/mutex.h>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <iresearch/common/serializer/buffered_file_writer.hpp>
#include <memory>
#include <span>
#include <string_view>
#include <utility>

#include "iresearch/types.hpp"

namespace irs {

class ColFileWriter final {
 public:
  static constexpr size_t kChunkSize = size_t{64} << 10;
  static constexpr size_t kMaxQueued = 1024 * kChunkSize;
  static_assert(kChunkSize >= duckdb::BufferedFileWriter::DIRECT_WRITE_SIZE);

  using Output = std::unique_ptr<duckdb::BufferedFileWriter>;
  using Opener = absl::AnyInvocable<Output()>;

  explicit ColFileWriter(Opener open) noexcept : _open{std::move(open)} {}
  ~ColFileWriter() noexcept { delete _spare.load(std::memory_order_relaxed); }

  uint64_t Append(std::string_view bytes);

  uint64_t AppendAligned(std::span<const std::string_view> parts);

  uint64_t AppendString(std::string_view string);

  uint64_t Size() const {
    absl::MutexLock lock{&_mutex};
    return _end;
  }

  Output Finish();

 private:
  struct Buffer {
    std::array<byte_type, kChunkSize> bytes;
    std::unique_ptr<Buffer> next;
    uint32_t copying = 0;
  };

  class Queue {
   public:
    ~Queue() noexcept {
      while (Pop()) {
      }
    }

    bool Empty() const noexcept { return !_head; }
    const Buffer& Front() const noexcept { return *_head; }
    Buffer& Back() noexcept { return *_tail; }
    Buffer& Push(std::unique_ptr<Buffer> buffer) noexcept;
    std::unique_ptr<Buffer> Pop() noexcept;

   private:
    std::unique_ptr<Buffer> _head;
    Buffer* _tail = nullptr;
  };

  std::unique_ptr<Buffer> Acquire();
  void Recycle(std::unique_ptr<Buffer> buffer) noexcept;
  uint64_t Write(bool align, std::span<const std::string_view> parts);
  duckdb::BufferedFileWriter& Out();
  void TakeReady(Queue& batch) ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  void Fail(std::exception_ptr error) noexcept
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  void ThrowIfFailed() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  bool HasRoom() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  bool Idle() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  bool Settled() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);

  Opener _open;
  Output _out;
  std::atomic<Buffer*> _spare = nullptr;
  mutable absl::Mutex _mutex;
  uint64_t _base ABSL_GUARDED_BY(_mutex) = 0;
  uint64_t _end ABSL_GUARDED_BY(_mutex) = 0;
  size_t _queued ABSL_GUARDED_BY(_mutex) = 0;
  size_t _copying ABSL_GUARDED_BY(_mutex) = 0;
  bool _writing ABSL_GUARDED_BY(_mutex) = false;
  std::exception_ptr _error ABSL_GUARDED_BY(_mutex);
  Queue _chunks ABSL_GUARDED_BY(_mutex);
};

}  // namespace irs
