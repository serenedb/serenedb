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
#include <cstdint>
#include <type_traits>
#include <utility>

#include "iresearch/formats/column/codecs/numeric_axis.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/meta/dispatch.hpp"

namespace irs::codecs {

template<typename T>
using StoredOf = std::conditional_t<
  sizeof(T) == 1, uint8_t,
  std::conditional_t<sizeof(T) == 2, uint16_t,
                     std::conditional_t<sizeof(T) == 4, uint32_t, uint64_t>>>;

template<typename T>
inline constexpr bool kOneNumber = sizeof(T) <= sizeof(uint64_t);

template<typename T>
inline constexpr StoredOf<T> kBias = [] {
  if constexpr (kOneNumber<T> && std::is_integral_v<T> && std::is_signed_v<T>) {
    return static_cast<StoredOf<T>>(StoredOf<T>{1} << (8 * sizeof(T) - 1));
  } else {
    return StoredOf<T>{0};
  }
}();

}  // namespace irs::codecs
