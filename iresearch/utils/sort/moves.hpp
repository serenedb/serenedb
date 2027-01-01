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

#include <cstddef>
#include <cstring>

#include "iresearch/utils/compiler.hpp"

namespace irs::ordering::detail {

template<typename T, size_t N>
struct Scratch {
  alignas(T) std::byte bytes[sizeof(T) * N];

  T* Data() { return reinterpret_cast<T*>(bytes); }
};

template<typename T>
IRS_FORCE_INLINE void CopyOne(T* to, const T* from) {
  std::memcpy(static_cast<void*>(to), static_cast<const void*>(from),
              sizeof(T));
}

template<typename T>
IRS_FORCE_INLINE T* Pick(bool first, T* a, T* b) {
  return __builtin_unpredictable(first) ? a : b;
}

}  // namespace irs::ordering::detail
