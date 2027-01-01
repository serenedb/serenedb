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

#include <absl/base/optimization.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>

namespace irs {

inline void StreamLine(void* target, const void* source) {
  using Block = uint8_t __attribute__((vector_size(32)));
  auto* to = static_cast<uint8_t*>(target);
  const auto* from = static_cast<const uint8_t*>(source);
  for (size_t at = 0; at < ABSL_CACHELINE_SIZE; at += sizeof(Block)) {
    Block block;
    std::memcpy(&block, from + at, sizeof(block));
    __builtin_nontemporal_store(block, reinterpret_cast<Block*>(to + at));
  }
}

inline void StreamCopy(void* target, const void* source, size_t bytes) {
  auto* to = static_cast<uint8_t*>(target);
  const auto* from = static_cast<const uint8_t*>(source);
  const size_t before =
    std::min(bytes, -reinterpret_cast<uintptr_t>(to) % ABSL_CACHELINE_SIZE);
  std::memcpy(to, from, before);
  to += before;
  from += before;
  bytes -= before;
  const size_t whole = bytes - bytes % ABSL_CACHELINE_SIZE;
  for (size_t at = 0; at < whole; at += ABSL_CACHELINE_SIZE) {
    StreamLine(to + at, from + at);
  }
  std::memcpy(to + whole, from + whole, bytes - whole);
  std::atomic_thread_fence(std::memory_order_seq_cst);
}

}  // namespace irs
