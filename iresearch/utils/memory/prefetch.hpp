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

#include <cstddef>
#include <cstdint>

#include "iresearch/utils/compiler.hpp"

namespace irs {

template<int kWrite = 0, int kLocality = 3>
IRS_FORCE_INLINE inline void PrefetchLines(const void* from,
                                           size_t bytes) noexcept {
  const auto begin = reinterpret_cast<uintptr_t>(from);
  const auto last = begin + bytes - 1;
  for (auto line = begin & ~uintptr_t{ABSL_CACHELINE_SIZE - 1}; line <= last;
       line += ABSL_CACHELINE_SIZE) {
    __builtin_prefetch(reinterpret_cast<const void*>(line), kWrite, kLocality);
  }
}

}  // namespace irs
