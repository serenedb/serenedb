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

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/strings/escaping.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <optional>
#include <string_view>

#include "iresearch/utils/compiler.hpp"

namespace irs {

template<int DigitBits>
IRS_FORCE_INLINE constexpr uint64_t EightDigits(uint64_t bits) noexcept {
  constexpr auto kDigits = [](int count, uint64_t copies) {
    return ((uint64_t{1} << count * DigitBits) - 1) * copies;
  };
  bits &= kDigits(8, 1);
  bits = (bits | bits << (32 - 4 * DigitBits)) & kDigits(4, 0x0000000100000001);
  bits = (bits | bits << (16 - 2 * DigitBits)) & kDigits(2, 0x0001000100010001);
  bits = (bits | bits << (8 - DigitBits)) & kDigits(1, 0x0101010101010101);
  return bits | 0x3030303030303030;
}

template<int DigitBits, bool Upper = false>
class DigitsText {
 public:
  template<typename T>
  explicit DigitsText(T value) noexcept
    : _size{static_cast<size_t>(
        std::max((std::bit_width(value) + DigitBits - 1) / DigitBits, 1))} {
    auto* const end = _digits.data() + _digits.size();
    if constexpr (DigitBits == 4) {
      unsigned char bytes[sizeof(T)];
      for (auto* out = bytes + sizeof(T); out != bytes;) {
        out -= sizeof(uint64_t);
        absl::big_endian::Store64(out, static_cast<uint64_t>(value));
        if constexpr (sizeof(T) > sizeof(uint64_t)) {
          value >>= 64;
        }
      }
      absl::BytesToHexStringInternal<Upper>(bytes, end - 2 * sizeof(T),
                                            sizeof(T));
    } else {
      auto* out = end;
      do {
        out -= sizeof(uint64_t);
        absl::big_endian::Store64(
          out, EightDigits<DigitBits>(static_cast<uint64_t>(value)));
        value >>= 8 * DigitBits;
      } while (value != 0);
    }
  }

  std::string_view View() const noexcept {
    return {_digits.data() + _digits.size() - _size, _size};
  }

 private:
  std::array<char, 128> _digits;
  size_t _size;
};

inline size_t BitsToBytes(std::string_view bits, uint8_t* out) noexcept {
  uint64_t wrong = 0;
  const auto pack = [&](const char* digits) IRS_FORCE_INLINE {
    const auto word = absl::big_endian::Load64(digits);
    wrong |= word ^ 0x3030303030303030;
    *out++ = static_cast<uint8_t>(
      ((word & 0x0101010101010101) * 0x0102040810204080) >> 56);
  };
  const auto* digits = bits.data();
  const auto* const end = digits + bits.size();
  if (const auto first = bits.size() % 8; first != 0) {
    char padded[8];
    std::memset(padded, '0', sizeof(padded));
    std::memcpy(padded + sizeof(padded) - first, digits, first);
    pack(padded);
    digits += first;
  }
  for (; digits != end; digits += 8) {
    pack(digits);
  }
  if ((wrong & 0xFEFEFEFEFEFEFEFE) == 0) {
    return bits.size();
  }
  return absl::c_find_if_not(bits,
                             [](char c) { return c == '0' || c == '1'; }) -
         bits.begin();
}

inline std::optional<uint32_t> ReadHexDigits(std::string_view text,
                                             size_t count) noexcept {
  if (text.size() < count) {
    return std::nullopt;
  }
  uint32_t value = 0;
  for (const char digit : text.substr(0, count)) {
    if (!absl::IsHexDigit(digit)) {
      return std::nullopt;
    }
    value = value << 4 | static_cast<uint32_t>(absl::HexDigitValue(digit));
  }
  return value;
}

inline size_t HexToBytes(std::string_view hex, uint8_t* out) noexcept {
  const auto* digits = hex.data();
  bool valid = true;
  if (hex.size() % 2 != 0) {
    valid = absl::IsHexDigit(*digits);
    *out++ = static_cast<uint8_t>(absl::HexDigitValue(*digits++));
  }
  const auto size = hex.size() / 2;
  for (size_t i = 0; i != size; ++i) {
    const auto high = digits[2 * i];
    const auto low = digits[2 * i + 1];
    valid &= absl::IsHexDigit(high);
    valid &= absl::IsHexDigit(low);
    out[i] = static_cast<uint8_t>(absl::HexDigitValue(high) << 4 |
                                  absl::HexDigitValue(low));
  }
  return valid ? hex.size()
               : absl::c_find_if_not(hex, absl::IsHexDigit) - hex.begin();
}

}  // namespace irs
