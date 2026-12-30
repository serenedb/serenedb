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

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/compression/fsst_decoder.hpp"

namespace irs::fsst12 {

using fsst::Decompress;
using fsst::DecompressPrefix;
using fsst::kCorrupt;
using fsst::kOutOfBounds;
using fsst::kVersionMismatch;

inline constexpr size_t kMaxSymbols = 4096;
inline constexpr size_t kMaxTableSize = 8 + 16 + 4096 + 32768;
inline constexpr size_t kPrefixSlack = 15;

struct Decoder {
  uint8_t lengths[kMaxSymbols];
  uint64_t symbols[kMaxSymbols];

  template<bool kClip, typename Room>
  size_t Decode(const uint8_t* in, size_t in_size, uint8_t* IRS_RESTRICT out,
                size_t capacity, Room room) const noexcept;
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

template<typename Room, typename Visit>
IRS_FORCE_INLINE inline bool ForEachCode(const uint8_t* in, size_t in_size,
                                         Room room, Visit visit) noexcept {
  size_t pos = 0;
  while (room() && pos + 3 <= in_size) {
    uint32_t code = 0;
    std::memcpy(&code, in + pos, 3);
    pos += 3;
    visit(code & 4095);
    visit(code >> 12);
  }
  if (room() && pos != in_size) {
    if (in_size - pos != 2) {
      return false;
    }
    uint16_t code;
    std::memcpy(&code, in + pos, sizeof(code));
    visit(code & 4095);
  }
  return true;
}

}  // namespace detail

template<bool kClip, typename Room>
IRS_FORCE_INLINE inline size_t Decoder::Decode(const uint8_t* in,
                                               size_t in_size,
                                               uint8_t* IRS_RESTRICT out,
                                               size_t capacity,
                                               Room room) const noexcept {
  size_t size = 0;
  if (!detail::ForEachCode(
        in, in_size, [&] IRS_FORCE_INLINE { return room(size); },
        [&](uint32_t code) IRS_FORCE_INLINE {
          fsst::detail::Put<kClip>(*this, code, out, size, capacity);
        })) [[unlikely]] {
    return kCorrupt;
  }
  return size;
}

IRS_FORCE_INLINE inline size_t DecodedSize(const Decoder& decoder,
                                           const uint8_t* in,
                                           size_t in_size) noexcept {
  size_t size = 0;
  if (!detail::ForEachCode(
        in, in_size, [] IRS_FORCE_INLINE { return true; },
        [&](uint32_t code) IRS_FORCE_INLINE { size += decoder.lengths[code]; }))
    [[unlikely]] {
    return kCorrupt;
  }
  return size;
}

}  // namespace irs::fsst12
