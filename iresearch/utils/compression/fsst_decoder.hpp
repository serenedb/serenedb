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
#include <cstring>
#include <limits>

#include "iresearch/utils/compiler.hpp"

namespace irs::fsst {

inline constexpr uint32_t kVersionMismatch = 0xFFFFFFFE;
inline constexpr uint32_t kOutOfBounds = 0xFFFFFFFF;
inline constexpr size_t kCorrupt = std::numeric_limits<size_t>::max();

namespace detail {

template<bool kClip, typename Decoder>
IRS_FORCE_INLINE inline void Put(const Decoder& decoder, uint32_t code,
                                 uint8_t* IRS_RESTRICT out, size_t& size,
                                 size_t capacity) noexcept {
  const size_t length = decoder.lengths[code];
  if (!kClip || size + sizeof(uint64_t) <= capacity) {
    std::memcpy(out + size, &decoder.symbols[code], sizeof(uint64_t));
  } else {
    const auto* symbol =
      reinterpret_cast<const uint8_t*>(&decoder.symbols[code]);
    for (size_t i = 0; i < length && size + i < capacity; ++i) {
      out[size + i] = symbol[i];
    }
  }
  size += length;
}

template<typename Decoder>
IRS_NO_INLINE size_t DecompressClipped(const Decoder& decoder,
                                       const uint8_t* in, size_t in_size,
                                       uint8_t* out, size_t capacity) noexcept {
  return decoder.template Decode<true>(in, in_size, out, capacity,
                                       [](size_t) { return true; });
}

}  // namespace detail

template<typename Decoder>
IRS_FORCE_INLINE inline size_t Decompress(const Decoder& decoder,
                                          const uint8_t* in, size_t in_size,
                                          uint8_t* IRS_RESTRICT out,
                                          size_t capacity) noexcept {
  if (in_size > capacity / sizeof(uint64_t)) [[unlikely]] {
    return detail::DecompressClipped(decoder, in, in_size, out, capacity);
  }
  return decoder.template Decode<false>(in, in_size, out, 0,
                                        [](size_t) { return true; });
}

template<typename Decoder>
IRS_FORCE_INLINE inline size_t DecompressPrefix(const Decoder& decoder,
                                                const uint8_t* in,
                                                size_t in_size,
                                                uint8_t* IRS_RESTRICT out,
                                                size_t bytes) noexcept {
  return decoder.template Decode<false>(
    in, in_size, out, 0, [bytes](size_t written) { return written < bytes; });
}

}  // namespace irs::fsst
