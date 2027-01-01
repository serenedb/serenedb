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
#include <cstddef>
#include <cstdint>
#include <span>

namespace irs::encoding {

class CodeSet {
 public:
  static constexpr size_t kTogether = 32;

  void Set(std::span<const uint16_t> codes) noexcept;

  void Find(const uint16_t* codes, size_t count,
            uint32_t* found) const noexcept;

 private:
  alignas(64) std::array<uint16_t, 64> _low;
  alignas(64) std::array<uint16_t, 64> _middle;
  alignas(64) std::array<uint16_t, 32> _high;
  alignas(16) std::array<std::array<uint8_t, 16>, 4> _quarters;
};

}  // namespace irs::encoding
