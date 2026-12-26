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

#include <array>
#include <cstdint>

#include "iresearch/common/typedefs.hpp"

namespace duckdb {

static constexpr auto SET_BIT_POSITIONS = [] {
  std::array<std::array<uint8_t, 8>, 256> positions{};
  for (idx_t byte = 0; byte < 256; byte++) {
    idx_t count = 0;
    for (uint8_t bit = 0; bit < 8; bit++) {
      if ((byte >> bit) & 1) {
        positions[byte][count++] = bit;
      }
    }
  }
  return positions;
}();

}  // namespace duckdb
