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

#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>

#include "iresearch/utils/shared.hpp"

namespace irs::fsst {

inline constexpr uint8_t kEscape = 255;
inline constexpr size_t kMaxSymbols = 255;
inline constexpr size_t kMaxTableSize = 17 + kMaxSymbols * 8;
inline constexpr uint32_t kVersionMismatch = 0xFFFFFFFE;
inline constexpr uint32_t kOutOfBounds = 0xFFFFFFFF;
inline constexpr size_t kCorrupt = std::numeric_limits<size_t>::max();
inline constexpr size_t kPrefixSlack = 31;

struct Decoder {
  uint64_t symbols[kMaxSymbols];
  uint8_t lengths[kMaxSymbols];
};

class Encoder;

struct EncoderDelete {
  void operator()(Encoder* encoder) const noexcept;
};

using EncoderPtr = std::unique_ptr<Encoder, EncoderDelete>;

EncoderPtr Train(size_t n, const size_t* lengths,
                 const uint8_t* const* strings);

size_t Export(const Encoder& encoder, uint8_t* out) noexcept;

size_t Compress(const Encoder& encoder, size_t n, const size_t* lengths,
                const uint8_t* const* strings, size_t capacity, uint8_t* out,
                size_t* out_lengths, uint8_t** out_strings);

uint32_t Import(Decoder& decoder, const uint8_t* table, size_t size) noexcept;

namespace detail {

IRS_FORCE_INLINE inline uint64_t EscapeMask(uint64_t block) noexcept {
  return (block & 0x8080808080808080ULL) &
         ((((~block) & 0x7F7F7F7F7F7F7F7FULL) + 0x7F7F7F7F7F7F7F7FULL) ^
          0x8080808080808080ULL);
}

IRS_FORCE_INLINE inline void Put(const Decoder& decoder, uint8_t code,
                                 uint8_t*& out) noexcept {
  std::memcpy(out, &decoder.symbols[code], sizeof(uint64_t));
  out += decoder.lengths[code];
}

size_t DecompressClipped(const Decoder& decoder, const uint8_t* in,
                         const uint8_t* end, uint8_t* begin, size_t size,
                         size_t capacity) noexcept;

}  // namespace detail

IRS_FORCE_INLINE inline size_t Decompress(const Decoder& decoder,
                                          const uint8_t* in, size_t in_size,
                                          uint8_t* out,
                                          size_t capacity) noexcept {
  const uint8_t* const end = in + in_size;
  uint8_t* const begin = out;
  if (capacity >= 64 && in_size >= 8) {
    const uint8_t* const block_end = end - 8;
    uint8_t* const out_end = begin + capacity - 64;
    while (out <= out_end && in <= block_end) {
      uint64_t block;
      std::memcpy(&block, in, sizeof(block));
      const uint64_t escapes = detail::EscapeMask(block);
      if (!escapes) [[likely]] {
        for (size_t k = 0; k < 8; ++k) {
          detail::Put(decoder, static_cast<uint8_t>(block >> (8 * k)), out);
        }
        in += 8;
        continue;
      }
      if ((static_cast<uint32_t>(block) & static_cast<uint32_t>(block >> 32) &
           0x00FF00FFU) == 0x00FF00FFU) {
        out[0] = static_cast<uint8_t>(block >> 8);
        out[1] = static_cast<uint8_t>(block >> 24);
        out[2] = static_cast<uint8_t>(block >> 40);
        out[3] = static_cast<uint8_t>(block >> 56);
        out += 4;
        in += 8;
        continue;
      }
      const auto first = static_cast<size_t>(std::countr_zero(escapes) >> 3);
      for (size_t k = 0; k < first; ++k) {
        detail::Put(decoder, static_cast<uint8_t>(block >> (8 * k)), out);
      }
      if (first == 7) {
        in += 7;
        continue;
      }
      *out++ = static_cast<uint8_t>(block >> (8 * (first + 1)));
      in += first + 2;
    }
  }
  const auto size = static_cast<size_t>(out - begin);
  if (static_cast<size_t>(end - in) * 8 > capacity - size) {
    return detail::DecompressClipped(decoder, in, end, begin, size, capacity);
  }
  while (in < end) {
    const uint8_t code = *in++;
    if (code != kEscape) {
      detail::Put(decoder, code, out);
    } else {
      if (in == end) {
        return kCorrupt;
      }
      *out++ = *in++;
    }
  }
  return static_cast<size_t>(out - begin);
}

inline size_t DecompressPrefix(const Decoder& decoder, const uint8_t* in,
                               size_t in_size, uint8_t* out,
                               size_t bytes) noexcept {
  const uint8_t* const end = in + in_size;
  uint8_t* const begin = out;
  if (in_size >= 4) {
    const uint8_t* const block_end = end - 4;
    while (static_cast<size_t>(out - begin) < bytes && in <= block_end) {
      uint32_t block;
      std::memcpy(&block, in, sizeof(block));
      const uint32_t escapes = static_cast<uint32_t>(detail::EscapeMask(block));
      if (!escapes) {
        for (size_t k = 0; k < 4; ++k) {
          detail::Put(decoder, static_cast<uint8_t>(block >> (8 * k)), out);
        }
        in += 4;
        continue;
      }
      const auto first = static_cast<size_t>(std::countr_zero(escapes) >> 3);
      for (size_t k = 0; k < first; ++k) {
        detail::Put(decoder, static_cast<uint8_t>(block >> (8 * k)), out);
      }
      in += first;
      if (in + 1 >= end) {
        return kCorrupt;
      }
      *out++ = in[1];
      in += 2;
    }
  }
  while (static_cast<size_t>(out - begin) < bytes && in < end) {
    const uint8_t code = *in++;
    if (code != kEscape) {
      detail::Put(decoder, code, out);
    } else {
      if (in == end) {
        return kCorrupt;
      }
      *out++ = *in++;
    }
  }
  return static_cast<size_t>(out - begin);
}

}  // namespace irs::fsst
