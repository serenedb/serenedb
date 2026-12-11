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

#include <cstdint>

namespace irs::pg {

inline constexpr int32_t kVarHdrSz = 4;

constexpr int32_t NumericTypmod(int32_t precision, int32_t scale) {
  return ((precision << 16) | (scale & 0x7FF)) + kVarHdrSz;
}

constexpr int32_t NumericTypmodPrecision(int32_t typmod) {
  return ((typmod - kVarHdrSz) >> 16) & 0xFFFF;
}

constexpr int32_t NumericTypmodScale(int32_t typmod) {
  return (((typmod - kVarHdrSz) & 0x7FF) ^ 1024) - 1024;
}

}  // namespace irs::pg
