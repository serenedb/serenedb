////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018 ArangoDB GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
///
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/base/internal/endian.h>

#include <bit>
#include <concepts>
#include <optional>
#include <type_traits>

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"

namespace irs {

IRS_FORCE_INLINE inline uint64_t LoadPartial64(const uint8_t* in,
                                               size_t size) noexcept {
  if (size >= 4) {
    const uint64_t low = absl::little_endian::Load32(in);
    const uint64_t high = absl::little_endian::Load32(in + size - 4);
    return low | (high << (8 * (size - 4)));
  }
  if (size == 0) {
    return 0;
  }
  return uint64_t{in[0]} | (uint64_t{in[size / 2]} << (8 * (size / 2))) |
         (uint64_t{in[size - 1]} << (8 * (size - 1)));
}

template<typename Combine, std::same_as<uint8_t>... Bytes>
IRS_FORCE_INLINE uint64_t CountSetBits(size_t size, Combine&& combine,
                                       const Bytes*... bytes) noexcept {
  constexpr size_t kStep = sizeof(uint64_t);
  uint64_t total = 0;
  size_t at = 0;
  for (; at + kStep <= size; at += kStep) {
    total += std::popcount(combine(absl::little_endian::Load64(bytes + at)...));
  }
  return total +
         std::popcount(combine(LoadPartial64(bytes + at, size - at)...));
}

template<typename T, size_t N = sizeof(T)>
struct bytes_io;

template<typename T>
struct bytes_io<T, sizeof(uint32_t)> {
  static constexpr T kMaxVSize = 5;
  static constexpr T kMask = 0x80;

  template<typename InputIterator>
  static T vread(InputIterator& in) {
    static_assert(
      std::is_same_v<typename std::iterator_traits<InputIterator>::value_type,
                     byte_type>);
    T out = *in;
    ++in;
    if (!(out & kMask)) [[likely]] {
      return out;
    }
    return vread_tail(in, out);
  }

  template<typename InputIterator>
  static T vread_tail(InputIterator& in, T out) {
    out -= kMask;
    T b = *in;
    ++in;
    out += b << 7;
    if (!(b & kMask)) {
      return out;
    }

    out -= kMask << 7;
    b = *in;
    ++in;
    out += b << 14;
    if (!(b & kMask)) {
      return out;
    }

    out -= kMask << 14;
    b = *in;
    ++in;
    out += b << 21;
    if (!(b & kMask)) {
      return out;
    }

    out -= kMask << 21;
    b = *in;
    ++in;
    out += b << 28;
    return out;
  }

  /// @returns number of bytes required to store value in variable length format
  static uint32_t vsize(uint32_t value) {
    // compute 0 == value ? 1 : 1 + floor(log2(value)) / 7

    const uint32_t log2 = std::bit_width(value | 0x1) - 1;

    // division within range [1;31]
    return (73 + 9 * log2) >> 6;
  }
};

template<typename T>
struct bytes_io<T, sizeof(uint64_t)> {
  static constexpr T kMaxVSize = 10;
  static constexpr T kMask = 0x80;

  template<typename InputIterator>
  static T vread(InputIterator& in) {
    static_assert(
      std::is_same_v<typename std::iterator_traits<InputIterator>::value_type,
                     byte_type>);
    T out = *in;
    ++in;
    if (!(out & kMask)) [[likely]] {
      return out;
    }
    return vread_tail(in, out);
  }

  template<typename InputIterator>
  static T vread_tail(InputIterator& in, T out) {
    out -= kMask;
    T b = *in;
    ++in;
    out += b << 7;
    if (!(b & kMask)) {
      return out;
    }

    out -= kMask << 7;
    b = *in;
    ++in;
    out += b << 14;
    if (!(b & kMask)) {
      return out;
    }

    out -= kMask << 14;
    b = *in;
    ++in;
    out += b << 21;
    if (!(b & kMask)) {
      return out;
    }

    out -= kMask << 21;
    b = *in;
    ++in;
    out += b << 28;
    if (!(b & kMask)) {
      return out;
    }

    out -= kMask << 28;
    b = *in;
    ++in;
    out += b << 35;
    if (!(b & kMask)) {
      return out;
    }

    out -= kMask << 35;
    b = *in;
    ++in;
    out += b << 42;
    if (!(b & kMask)) {
      return out;
    }

    out -= kMask << 42;
    b = *in;
    ++in;
    out += b << 49;
    if (!(b & kMask)) {
      return out;
    }

    out -= kMask << 49;
    b = *in;
    ++in;
    out += b << 56;
    if (!(b & kMask)) {
      return out;
    }

    out -= kMask << 56;
    b = *in;
    ++in;
    out += b << 63;
    return out;
  }

  /// @returns number of bytes required to store value in variable length format
  static uint64_t vsize(uint64_t value) {
    // compute 0 == value ? 1 : 1 + floor(log2(value)) / 7

    const uint64_t log2 = std::bit_width(value | 0x1) - 1;

    // division within range [1;63]
    return (73 + 9 * log2) >> 6;
  }
};

/// @brief read a variable-size encoded value of type T from 'in'
///        will increment 'in' to position after the end of the read value
///        variable-size encoding allows using less bytes for small values
template<typename T, typename Iterator>
inline T vread(Iterator& in) {
  return bytes_io<T, sizeof(T)>::vread(in);
}

template<typename T>
IRS_FORCE_INLINE std::optional<T> ReadVarint(const byte_type*& in,
                                             const byte_type* end) noexcept {
  static_assert(std::is_unsigned_v<T>);
  constexpr uint32_t kBits = 8 * sizeof(T);
  T value = 0;
  for (uint32_t shift = 0; in != end && shift < kBits; shift += 7) {
    const byte_type b = *in++;
    const T bits = b & 0x7Fu;
    if (kBits - shift < 7 && bits >> (kBits - shift) != 0) {
      return std::nullopt;
    }
    value |= bits << shift;
    if (b < 0x80) {
      return value;
    }
  }
  return std::nullopt;
}

template<typename N, std::invocable<byte_type> Assign>
IRS_FORCE_INLINE void WriteVarint(N n, Assign&& assign) {
  static_assert(std::is_unsigned_v<N>);
  static_assert(sizeof(N) >= 4,
                "Otherwise probably better to use fixed size format");
  static constexpr N kMax = 0x80;
  while (n >= kMax) [[unlikely]] {
    assign(static_cast<byte_type>(n | kMax));
    n >>= 7;
  }
  assign(static_cast<byte_type>(n));
}

template<typename N, std::output_iterator<byte_type> Out>
IRS_FORCE_INLINE void WriteVarint(N n, Out& out) {
  WriteVarint(n, [&](byte_type b) { *out++ = b; });
}

}  // namespace irs
