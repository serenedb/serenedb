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

namespace irs::containers {

//! Whether an element is small enough for a flat container; what is only
//! declared so far counts as small
template<typename... Ts>
consteval bool FitsSlot() {
#if !defined(ABSL_HAVE_ADDRESS_SANITIZER) && \
  !defined(ABSL_HAVE_MEMORY_SANITIZER)
  if constexpr ((requires { sizeof(Ts); } && ...)) {
    static_assert((sizeof(Ts) + ...) <= 128,
                  "NodeHashMap and NodeHashSet are for elements this large; "
                  "absl::flat_hash_map and absl::flat_hash_set take any size");
  }
#endif
  return true;
}

}  // namespace irs::containers
