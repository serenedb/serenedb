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
#include <memory>

#include "iresearch/utils/shared.hpp"

namespace irs::fsst12 {

inline constexpr size_t kMaxSymbols = 4096;
inline constexpr size_t kMaxTableSize = 8 + 16 + 4096 + 32768;
inline constexpr uint32_t kVersionMismatch = 0xFFFFFFFE;
inline constexpr uint32_t kOutOfBounds = 0xFFFFFFFF;
inline constexpr size_t kCorrupt = std::numeric_limits<size_t>::max();
inline constexpr size_t kPrefixSlack = 15;

struct Decoder {
  uint8_t lengths[kMaxSymbols];
  uint64_t symbols[kMaxSymbols];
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
                size_t* out_lengths, uint8_t** out_strings) noexcept;

uint32_t Import(Decoder& decoder, const uint8_t* table, size_t size) noexcept;

namespace detail {

inline void PutClipped(const Decoder& decoder, uint32_t code, uint8_t* out,
                       size_t& size, size_t capacity) noexcept {
  const size_t length = decoder.lengths[code];
  const auto* symbol = reinterpret_cast<const uint8_t*>(&decoder.symbols[code]);
  for (size_t i = 0; i < length && size + i < capacity; ++i) {
    out[size + i] = symbol[i];
  }
  size += length;
}

inline void Put(const Decoder& decoder, uint32_t code, uint8_t* out,
                size_t& size) noexcept {
  std::memcpy(out + size, &decoder.symbols[code], sizeof(uint64_t));
  size += decoder.lengths[code];
}

}  // namespace detail

IRS_FORCE_INLINE inline size_t Decompress(const Decoder& decoder,
                                          const uint8_t* in, size_t in_size,
                                          uint8_t* IRS_RESTRICT out,
                                          size_t capacity) noexcept {
  size_t pos = 0;
  size_t size = 0;
  while (size + 16 <= capacity && pos + 4 < in_size) {
    uint32_t code;
    std::memcpy(&code, in + pos, sizeof(code));
    pos += 3;
    detail::Put(decoder, code & 4095, out, size);
    detail::Put(decoder, (code >> 12) & 4095, out, size);
  }
  while (pos + 4 < in_size) {
    uint32_t code;
    std::memcpy(&code, in + pos, sizeof(code));
    pos += 3;
    detail::PutClipped(decoder, code & 4095, out, size, capacity);
    detail::PutClipped(decoder, (code >> 12) & 4095, out, size, capacity);
  }
  const size_t left = in_size - pos;
  if (left == 2) {
    uint16_t code;
    std::memcpy(&code, in + pos, sizeof(code));
    detail::PutClipped(decoder, code & 4095, out, size, capacity);
  } else if (left == 3) {
    uint32_t code = 0;
    std::memcpy(&code, in + pos, 3);
    detail::PutClipped(decoder, code & 4095, out, size, capacity);
    detail::PutClipped(decoder, (code >> 12) & 4095, out, size, capacity);
  } else if (left != 0) {
    return kCorrupt;
  }
  return size;
}

IRS_FORCE_INLINE inline size_t DecompressPrefix(const Decoder& decoder,
                                                const uint8_t* in,
                                                size_t in_size,
                                                uint8_t* IRS_RESTRICT out,
                                                size_t bytes) noexcept {
  size_t pos = 0;
  size_t size = 0;
  while (size < bytes && pos + 4 <= in_size) {
    uint32_t code;
    std::memcpy(&code, in + pos, sizeof(code));
    pos += 3;
    detail::Put(decoder, code & 4095, out, size);
    detail::Put(decoder, (code >> 12) & 4095, out, size);
  }
  if (size < bytes && pos + 3 == in_size) {
    uint32_t code = 0;
    std::memcpy(&code, in + pos, 3);
    pos += 3;
    detail::Put(decoder, code & 4095, out, size);
    detail::Put(decoder, (code >> 12) & 4095, out, size);
  }
  if (size < bytes && pos != in_size) {
    if (in_size - pos != 2) {
      return kCorrupt;
    }
    uint16_t code;
    std::memcpy(&code, in + pos, sizeof(code));
    detail::Put(decoder, code & 4095, out, size);
  }
  return size;
}

}  // namespace irs::fsst12
