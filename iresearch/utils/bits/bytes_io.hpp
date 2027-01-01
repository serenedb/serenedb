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
  if (at != size) {
    total += std::popcount(combine(LoadPartial64(bytes + at, size - at)...));
  }
  return total;
}

template<typename T>
struct bytes_io {
  static_assert(sizeof(T) == sizeof(uint32_t) || sizeof(T) == sizeof(uint64_t));

  static constexpr T kMaxVSize = (8 * sizeof(T) + 6) / 7;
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
    return vread_tail<7>(in, out);
  }

 private:
  //! Reads the byte that is shifted by kShift and the ones after it, each step
  //! is a function of its own, so the loop is always unrolled
  template<uint32_t kShift, typename InputIterator>
  static T vread_tail(InputIterator& in, T out) {
    out -= kMask << (kShift - 7);
    const T b = *in;
    ++in;
    out += b << kShift;
    if constexpr (kShift + 7 < 8 * sizeof(T)) {
      if (b & kMask) {
        return vread_tail<kShift + 7>(in, out);
      }
    }
    return out;
  }
};

/// @brief read a variable-size encoded value of type T from 'in'
///        will increment 'in' to position after the end of the read value
///        variable-size encoding allows using less bytes for small values
template<typename T, typename Iterator>
inline T vread(Iterator& in) {
  return bytes_io<T>::vread(in);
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
