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

#include <absl/base/config.h>

#include <cstdint>

#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

static constexpr idx_t READ_WITHIN_PAGE_BYTES = 4096;

inline const char* ReadableWithinPage(const char* data, idx_t count) {
#if !defined(ABSL_HAVE_ADDRESS_SANITIZER) && \
  !defined(ABSL_HAVE_MEMORY_SANITIZER) && !defined(ABSL_HAVE_THREAD_SANITIZER)
  if (count <= READ_WITHIN_PAGE_BYTES &&
      (reinterpret_cast<uintptr_t>(data) & (READ_WITHIN_PAGE_BYTES - 1)) <=
        READ_WITHIN_PAGE_BYTES - count) {
    asm("" : "+r"(data) : "m"(*data));
    return data;
  }
#endif
  return nullptr;
}

}  // namespace duckdb
