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

#include <atomic>

#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

class ReleasableMemory {
 public:
  using Release = void (*)(ReleasableMemory&) noexcept;

  explicit ReleasableMemory(Release release = nullptr) noexcept
    : _release{release} {}
  ReleasableMemory(const ReleasableMemory&) = delete;
  ReleasableMemory& operator=(const ReleasableMemory&) = delete;
  ~ReleasableMemory();

  void Hold(idx_t bytes) noexcept {
    const auto previous = _bytes.exchange(bytes, std::memory_order_relaxed);
    if ((previous == 0) != (bytes == 0)) [[unlikely]] {
      UpdateRegistration();
    }
  }
  bool Asked() const noexcept { return _asked.load(std::memory_order_relaxed); }
  void Answer() noexcept { _asked.store(false, std::memory_order_relaxed); }
  void Free() noexcept;
  bool AwaitFreed() const;

  static idx_t AskFor(idx_t missing);

 private:
  void UpdateRegistration() noexcept;
  void Unlink() noexcept;
  void Request() noexcept;

  ReleasableMemory* _next = nullptr;
  ReleasableMemory** _link = nullptr;
  Release _release;
  std::atomic<idx_t> _bytes{0};
  std::atomic<bool> _asked{false};
  std::atomic<bool> _freeing{false};
};

}  // namespace duckdb
