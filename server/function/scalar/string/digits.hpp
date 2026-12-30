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

#include <absl/base/internal/endian.h>
#include <absl/numeric/int128.h>
#include <absl/strings/escaping.h>

#include <array>
#include <bit>
#include <cstdint>
#include <type_traits>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/string.hpp"
#include "server/execution/expression/state.hpp"

namespace duckdb {

template<uint32_t DigitBits>
IRS_FORCE_INLINE uint64_t EightDigits(uint64_t bits) {
  constexpr auto kDigits = [](uint32_t count, uint64_t copies) {
    return ((uint64_t{1} << count * DigitBits) - 1) * copies;
  };
  bits &= kDigits(8, 1);
  bits = (bits | bits << (32 - 4 * DigitBits)) & kDigits(4, 0x0000000100000001);
  bits = (bits | bits << (16 - 2 * DigitBits)) & kDigits(2, 0x0001000100010001);
  bits = (bits | bits << (8 - DigitBits)) & kDigits(1, 0x0101010101010101);
  return absl::big_endian::FromHost64(bits | 0x3030303030303030);
}

template<uint32_t DigitBits, bool IsUpper>
IRS_FORCE_INLINE void WriteWord(uint64_t word, char* out) {
  if constexpr (DigitBits == 4) {
    const auto bytes = std::bit_cast<std::array<unsigned char, 8>>(
      absl::big_endian::FromHost64(word));
    absl::BytesToHexStringInternal<IsUpper>(bytes.data(), out, bytes.size());
  } else {
    static_assert(DigitBits == 1);
    for (uint32_t i = 0; i != 64; i += 8) {
      absl::little_endian::Store64(out + i,
                                   EightDigits<DigitBits>(word << i >> 56));
    }
  }
}

template<uint32_t DigitBits, bool IsUpper, typename T>
IRS_FORCE_INLINE string_t WriteNumber(ArenaAllocator& arena, T magnitude,
                                      bool is_negative = false) {
  constexpr uint32_t kBits = 8 * sizeof(T);
  constexpr uint32_t kMaxSize = 1 + kBits / DigitBits;
  using Word = std::conditional_t<kBits == 64, uint64_t, unsigned __int128>;
  const auto width =
    static_cast<uint32_t>(std::bit_width(static_cast<Word>(magnitude | 1)));
  const auto digits = irs::math::DivCeil64(width, DigitBits);
  return StringVector::WriteToHeap(
    arena, kMaxSize, [&](char* out) IRS_FORCE_INLINE {
      *out = '-';
      out += is_negative;
      const auto aligned = magnitude << (kBits - digits * DigitBits);
      if constexpr (kBits == 64) {
        WriteWord<DigitBits, IsUpper>(aligned, out);
      } else {
        WriteWord<DigitBits, IsUpper>(absl::Uint128High64(aligned), out);
        WriteWord<DigitBits, IsUpper>(absl::Uint128Low64(aligned),
                                      out + 64 / DigitBits);
      }
      return is_negative + digits;
    });
}

IRS_FORCE_INLINE inline string_t WriteOctal(ArenaAllocator& arena,
                                            uint64_t magnitude) {
  const auto digits =
    (static_cast<uint32_t>(std::bit_width(magnitude | 1)) + 2) / 3;
  const auto eight_before = [&](uint32_t last) IRS_FORCE_INLINE {
    return EightDigits<3>(magnitude >> 3 * last);
  };
  if (digits <= string_t::INLINE_LENGTH) {
    const auto text = absl::MakeUint128(eight_before(0), eight_before(8)) >>
                      (8 * (16 - digits));
    return std::bit_cast<string_t>(std::array{
      absl::Uint128Low64(text) << 32 | digits, absl::Uint128Low64(text >> 32)});
  }
  auto* const out = char_ptr_cast(arena.Allocate(digits));
  const auto middle = digits / 2 - 4;
  absl::little_endian::Store64(out, eight_before(digits - 8));
  absl::little_endian::Store64(out + middle, eight_before(digits - 8 - middle));
  absl::little_endian::Store64(out + digits - 8, eight_before(0));
  return string_t{out, digits};
}

template<typename T, uint32_t DigitBits, bool IsUpper = false>
void DigitsFunction(DataChunk& args, ExpressionState&, Vector& result) {
  auto& arena = StringVector::GetStringAllocator(result);
  UnaryExecutor::Execute<T, string_t>(
    args.data[0], result, [&](const T& value) IRS_FORCE_INLINE {
      if constexpr (!std::is_integral_v<T>) {
        return WriteNumber<DigitBits, IsUpper>(arena, value.ToUint128());
      } else {
        const uint64_t magnitude = static_cast<std::make_unsigned_t<T>>(value);
        if constexpr (DigitBits == 3) {
          return WriteOctal(arena, magnitude);
        } else {
          return WriteNumber<DigitBits, IsUpper>(arena, magnitude);
        }
      }
    });
}

}  // namespace duckdb
