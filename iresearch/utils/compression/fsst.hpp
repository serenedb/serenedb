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
#include <span>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/compression/fsst_decoder.hpp"

namespace irs::fsst {

inline constexpr uint8_t kEscape = 255;
inline constexpr size_t kMaxSymbols = 255;
inline constexpr size_t kMaxTableSize = 17 + kMaxSymbols * 8;
inline constexpr size_t kPrefixSlack = 31;
inline constexpr size_t kOutputSlack = 64;

struct Decoder {
  uint64_t symbols[kMaxSymbols + 1];
  uint8_t lengths[kMaxSymbols + 1];
  uint8_t length_ends[7];

  template<bool kClip, typename Room>
  size_t Decode(const uint8_t* in, size_t in_size, uint8_t* IRS_RESTRICT out,
                size_t capacity, Room room) const noexcept;
};

struct Decompressed {
  size_t strings = 0;
  size_t read = 0;
  size_t written = 0;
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

size_t CompressOne(const Encoder& encoder, const uint8_t* in, size_t length,
                   uint8_t* out) noexcept;

uint32_t Import(Decoder& decoder, const uint8_t* table, size_t size) noexcept;

size_t DecodedSize(const Decoder& decoder, const uint8_t* in,
                   size_t in_size) noexcept;

Decompressed DecompressStrings(const Decoder& decoder,
                               std::span<const uint8_t> in,
                               std::span<const uint32_t> sizes,
                               const uint32_t* gaps, uint8_t* IRS_RESTRICT out,
                               size_t capacity, uint32_t* ends) noexcept;

namespace detail {

template<typename Codes>
IRS_FORCE_INLINE Codes EscapeMask(Codes block) noexcept {
  constexpr Codes kHigh = ~Codes{0} / 255 * 0x80;
  constexpr Codes kLow = ~kHigh;
  return (block & kHigh) & ((((~block) & kLow) + kLow) ^ kHigh);
}

template<bool kClip>
IRS_FORCE_INLINE inline void PutByte(uint8_t byte, uint8_t* IRS_RESTRICT out,
                                     size_t& size, size_t capacity) noexcept {
  if (!kClip || size < capacity) {
    out[size] = byte;
  }
  ++size;
}

}  // namespace detail

template<bool kClip, typename Room>
IRS_FORCE_INLINE inline size_t Decoder::Decode(const uint8_t* in,
                                               size_t in_size,
                                               uint8_t* IRS_RESTRICT out,
                                               size_t capacity,
                                               Room room) const noexcept {
  size_t pos = 0;
  size_t size = 0;
  while (room(size) && pos + 4 <= in_size) {
    uint32_t block;
    std::memcpy(&block, in + pos, sizeof(block));
    const uint32_t escapes = detail::EscapeMask(block);
    if (!escapes) [[likely]] {
      for (size_t k = 0; k < 4; ++k) {
        detail::Put<kClip>(*this, in[pos + k], out, size, capacity);
      }
      pos += 4;
      continue;
    }
    if ((block & 0x00FF00FFU) == 0x00FF00FFU && room(size + 1)) {
      detail::PutByte<kClip>(in[pos + 1], out, size, capacity);
      detail::PutByte<kClip>(in[pos + 3], out, size, capacity);
      pos += 4;
      continue;
    }
    const auto first = static_cast<size_t>(std::countr_zero(escapes) >> 3);
    for (size_t k = 0; k < first; ++k) {
      detail::Put<kClip>(*this, in[pos + k], out, size, capacity);
    }
    pos += first;
    if (pos + 1 >= in_size) {
      return kCorrupt;
    }
    detail::PutByte<kClip>(in[pos + 1], out, size, capacity);
    pos += 2;
  }
  while (room(size) && pos < in_size) {
    const uint8_t code = in[pos++];
    if (code != kEscape) {
      detail::Put<kClip>(*this, code, out, size, capacity);
      continue;
    }
    if (pos == in_size) {
      return kCorrupt;
    }
    detail::PutByte<kClip>(in[pos++], out, size, capacity);
  }
  return size;
}

}  // namespace irs::fsst
