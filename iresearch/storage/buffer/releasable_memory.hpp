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

#include <absl/functional/any_invocable.h>

#include <atomic>

#include "iresearch/common/typedefs.hpp"

namespace duckdb {

class ReleasableMemory {
 public:
  explicit ReleasableMemory(absl::AnyInvocable<void()> release = {});
  ReleasableMemory(const ReleasableMemory&) = delete;
  ReleasableMemory& operator=(const ReleasableMemory&) = delete;
  ~ReleasableMemory();

  void Hold(idx_t bytes) noexcept {
    _bytes.store(bytes, std::memory_order_relaxed);
  }
  bool Asked() const noexcept { return _asked.load(std::memory_order_relaxed); }
  void Answer() noexcept { _asked.store(false, std::memory_order_relaxed); }
  void Free() noexcept {
    _asked.store(true, std::memory_order_relaxed);
    _freeing.store(true, std::memory_order_relaxed);
  }
  bool AwaitFreed() const;

  static idx_t AskFor(idx_t missing);

 private:
  std::atomic<idx_t> _bytes{0};
  std::atomic<bool> _asked{false};
  std::atomic<bool> _freeing{false};
  absl::AnyInvocable<void()> _release;
};

}  // namespace duckdb
