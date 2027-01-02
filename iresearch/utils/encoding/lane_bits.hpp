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

#include "iresearch/utils/basic_types.hpp"

namespace irs::encoding {

inline constexpr size_t kLaneBytes = 64;

template<typename Word>
inline constexpr size_t kWordLanes = kLaneBytes / sizeof(Word);

template<typename Word>
void PackLanes(Word* values, const uint8_t* ids, const uint8_t* widths,
               size_t count, byte_type* out, size_t bit) noexcept;

template<typename Word>
void UnpackLanes(const byte_type* in, size_t bit, uint8_t* ids,
                 const uint8_t* widths, size_t count, size_t wanted,
                 Word* out) noexcept;

}  // namespace irs::encoding
