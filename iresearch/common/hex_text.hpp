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

#include <absl/strings/escaping.h>

#include <bit>
#include <cstdint>

#include "iresearch/common/typedefs.hpp"
#include "iresearch/utils/simd.hpp"

namespace duckdb {

struct HexText {
  static idx_t ReadPairs(const char* text, idx_t pairs, char* out) {
    idx_t read = 0;
    while (read + 16 <= pairs && ReadBlock<16>(text + 2 * read, out + read)) {
      read += 16;
    }
    if (read + 8 <= pairs && ReadBlock<8>(text + 2 * read, out + read)) {
      read += 8;
    }
    if (read + 4 <= pairs && ReadBlock<4>(text + 2 * read, out + read)) {
      read += 4;
    }
    for (; read < pairs; read++) {
      const char high = text[2 * read];
      const char low = text[2 * read + 1];
      if (!absl::IsHexDigit(high) || !absl::IsHexDigit(low)) {
        break;
      }
      out[read] = static_cast<char>(absl::HexDigitValue(high) << 4 |
                                    absl::HexDigitValue(low));
    }
    return read;
  }

 private:
  template<size_t BYTES>
  static bool ReadBlock(const char* text, char* out) {
    static_assert(std::endian::native == std::endian::little);
    using Digits = irs::simd::Vec<uint8_t, 2 * BYTES>;
    using Pairs = irs::simd::Vec<uint16_t, BYTES>;
    using Bytes = irs::simd::Vec<uint8_t, BYTES>;
    const auto digits = irs::simd::Load<Digits>(text);
    const Digits number = digits - uint8_t{'0'};
    const Digits letter = (digits | uint8_t{0x20}) - uint8_t{'a'};
    const auto is_letter = letter < uint8_t{6};
    if (!irs::simd::AllLanes((number < uint8_t{10}) | is_letter)) {
      return false;
    }
    const Digits values = (digits & uint8_t{0xF}) +
                          (std::bit_cast<Digits>(is_letter) & uint8_t{9});
    const auto pairs = std::bit_cast<Pairs>(values);
    const Pairs joined = pairs << 4 | pairs >> 8;
    irs::simd::Store(out, __builtin_convertvector(joined, Bytes));
    return true;
  }
};

}  // namespace duckdb
