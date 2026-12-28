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
#include <absl/base/optimization.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <utility>

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/compression/bitpack.hpp"

namespace irs::block_codec {

inline constexpr uint32_t kRows = 32;
inline constexpr uint32_t kLanes = 8;
inline constexpr uint32_t kBlock = kRows * kLanes;
inline constexpr uint32_t kMaxWidth = 31;
inline constexpr uint32_t kMaxWholeWindowWidth = 16;

using simd::I32x8;
using simd::U32x16;
using simd::U32x8;
using simd::U64x4;
using simd::U8x16;
using simd::U8x32;

IRS_FORCE_INLINE constexpr uint32_t PackedSize(uint32_t len,
                                               uint32_t bits) noexcept {
  return (len * bits + 7) / 8;
}

template<uint32_t B, bool Mask = true>
IRS_FORCE_INLINE void PackVertical(const uint32_t* IRS_RESTRICT in,
                                   byte_type* IRS_RESTRICT out) noexcept {
  static_assert(B <= kMaxWidth);
  const auto mask = Opaque(U32x8{} + bitpack::LowMask<uint32_t, B>());
  bitpack::PackRows<uint32_t, kLanes, B>(
    out, [&]<uint32_t S>(U32x8& v) IRS_FORCE_INLINE {
      v = simd::Load<U32x8>(in + S * kLanes);
      if constexpr (Mask) {
        v &= mask;
      }
    });
}

template<uint32_t B>
void PackHorizontal(const uint32_t* IRS_RESTRICT in, uint32_t len,
                    byte_type* IRS_RESTRICT out) noexcept {
  static_assert(B <= kMaxWidth);
  if constexpr (B != 0) {
    uint32_t i = 0;
    constexpr uint32_t kStep = bitpack::kPackValues<B>;
    if constexpr (kStep > bitpack::kWindow) {
      for (; i + kStep <= len; i += kStep, out += bitpack::kPackBytes<B>) {
        bitpack::PackStep<B, uint32_t, true>(in + i, out);
      }
    }
    for (; i + bitpack::kWindow <= len; i += bitpack::kWindow, out += B) {
      bitpack::PackWindow<B>(in + i, out);
    }
    uint64_t acc = 0;
    uint32_t bits = 0;
    for (; i != len; ++i) {
      acc |= uint64_t{in[i] & bitpack::LowMask<uint32_t, B>()} << bits;
      bits += B;
      if (bits >= 32) {
        absl::little_endian::Store32(out, static_cast<uint32_t>(acc));
        out += sizeof(uint32_t);
        acc >>= 32;
        bits -= 32;
      }
    }
    for (; bits > 0; bits = bits > 8 ? bits - 8 : 0) {
      *out++ = static_cast<byte_type>(acc);
      acc >>= 8;
    }
  }
}

template<uint32_t B>
IRS_FORCE_INLINE uint32_t VectorGroups(uint32_t len) noexcept {
  return B <= kMaxWholeWindowWidth
           ? (len + bitpack::kWindow - 1) / bitpack::kWindow
           : len / bitpack::kWindow;
}

template<uint32_t B, uint32_t Add>
IRS_FORCE_INLINE void UnpackRest(const byte_type* IRS_RESTRICT in,
                                 uint32_t from, uint32_t len,
                                 uint32_t* IRS_RESTRICT out) noexcept {
  for (uint32_t i = from, bit = from * B; i != len; ++i, bit += B) {
    out[i] = (static_cast<uint32_t>(absl::little_endian::Load64(in + bit / 8) >>
                                    (bit % 8)) &
              bitpack::LowMask<uint32_t, B>()) +
             Add;
  }
}

template<uint32_t B, uint32_t Add, uint32_t kCount>
IRS_FORCE_INLINE void UnpackWindows(const byte_type* IRS_RESTRICT in,
                                    uint32_t* IRS_RESTRICT out) noexcept {
  [&]<uint32_t... G>(std::integer_sequence<uint32_t, G...>) IRS_FORCE_INLINE {
    (simd::Store(out + G * bitpack::kWindow,
                 bitpack::UnpackLanes<B, uint32_t>(in + G * B) + Add),
     ...);
  }(std::make_integer_sequence<uint32_t, kCount>{});
}

template<uint32_t B, uint32_t Add>
void UnpackHorizontal(const byte_type* IRS_RESTRICT in, uint32_t len,
                      uint32_t* IRS_RESTRICT out) noexcept {
  static_assert(B <= kMaxWidth);
  if constexpr (B == 0) {
    std::fill_n(out, len, Add);
  } else {
    const byte_type* from = in;
    auto* to = out;
    const auto unpack = [&]<uint32_t kCount>() IRS_FORCE_INLINE {
      UnpackWindows<B, Add, kCount>(from, to);
      from += kCount * B;
      to += kCount * bitpack::kWindow;
    };
    uint32_t left = VectorGroups<B>(len);
    if constexpr (B <= kMaxWholeWindowWidth) {
      constexpr uint32_t kShort = 4;
      const bool done =
        [&]<uint32_t... G>(std::integer_sequence<uint32_t, G...>)
          IRS_FORCE_INLINE {
            return ((unpack.template operator()<1>(),
                     ABSL_PREDICT_TRUE(len <= (G + 1) * bitpack::kWindow)) ||
                    ...);
          }(std::make_integer_sequence<uint32_t, kShort>{});
      if (done) {
        return;
      }
      left -= kShort;
    }
#pragma clang loop unroll(disable)
    while (left >= 4) [[unlikely]] {
      unpack.template operator()<4>();
      left -= 4;
    }
    if (left & 2) {
      unpack.template operator()<2>();
    }
    if (left & 1) {
      unpack.template operator()<1>();
    }
    if constexpr (B > kMaxWholeWindowWidth) {
      UnpackRest<B, Add>(from, 0, len % bitpack::kWindow, to);
    }
  }
}

template<typename V>
inline constexpr V kSteps =
  []<uint32_t... I>(std::integer_sequence<uint32_t, I...>) {
    return V{(I + 1)...};
  }(std::make_integer_sequence<uint32_t, simd::kLanes<V>>{});

template<typename V>
IRS_FORCE_INLINE void ScanGaps(V& gaps, V& carry) noexcept {
  simd::InclusiveScan(gaps);
  gaps += kSteps<V>;
  simd::AddCarry(gaps, carry);
}

inline IRS_FORCE_INLINE void ScanBlockGaps(U32x16& gaps,
                                           U32x16& carry) noexcept {
  simd::InclusiveScanByQuarters(gaps);
  gaps += kSteps<U32x16>;
  simd::AddCarry(gaps, carry);
}

inline IRS_FORCE_INLINE void ScanTail(doc_id_t* IRS_RESTRICT docs,
                                      uint32_t from, uint32_t len,
                                      uint32_t prev) noexcept {
  for (uint32_t i = from; i != len; ++i) {
    prev += static_cast<uint32_t>(docs[i]) + 1;
    docs[i] = static_cast<doc_id_t>(prev);
  }
}

inline IRS_FORCE_INLINE void ScanDocs(doc_id_t* IRS_RESTRICT docs, uint32_t len,
                                      doc_id_t prev) noexcept {
  U32x8 carry = U32x8{} + prev;
  uint32_t i = 0;
  for (; i + kLanes <= len; i += kLanes) {
    auto v = simd::Load<U32x8>(docs + i);
    ScanGaps(v, carry);
    simd::Store(docs + i, v);
  }
  ScanTail(docs, i, len, carry[0]);
}

template<uint32_t B>
void UnpackHorizontalDelta(const byte_type* IRS_RESTRICT in, uint32_t len,
                           doc_id_t prev, doc_id_t* IRS_RESTRICT out) noexcept {
  if constexpr (B != 0) {
    U32x8 carry = U32x8{} + prev;
    const auto unpack = [&](uint32_t g) IRS_FORCE_INLINE {
      auto gaps = bitpack::UnpackLanes<B, uint32_t>(in + g * B);
      ScanGaps(gaps, carry);
      simd::Store(out + g * bitpack::kWindow, gaps);
    };
    const uint32_t groups = VectorGroups<B>(len);
    uint32_t g = 0;
    if constexpr (B <= kMaxWholeWindowWidth) {
      unpack(g++);
      if (len <= bitpack::kWindow) [[likely]] {
        return;
      }
      unpack(g++);
      if (len <= 2 * bitpack::kWindow) [[likely]] {
        return;
      }
    }
#pragma clang loop unroll(disable)
    for (; g != groups; ++g) {
      unpack(g);
    }
    if constexpr (B > kMaxWholeWindowWidth) {
      const uint32_t from = groups * bitpack::kWindow;
      UnpackRest<B, 0>(in, from, len, reinterpret_cast<uint32_t*>(out));
      ScanTail(out, from, len, carry[0]);
    }
  } else {
    UnpackHorizontal<B, 0>(in, len, reinterpret_cast<uint32_t*>(out));
    ScanDocs(out, len, prev);
  }
}

template<uint32_t B, uint32_t Add>
IRS_FORCE_INLINE void UnpackVertical(const byte_type* IRS_RESTRICT in,
                                     uint32_t* IRS_RESTRICT out) noexcept {
  const U32x8 add = B == 0 ? Opaque(U32x8{} + Add) : U32x8{} + Add;
  bitpack::UnpackRows<uint32_t, kLanes, B>(
    in, [&]<uint32_t S>(U32x8 v)
          IRS_FORCE_INLINE { simd::Store(out + S * kLanes, v + add); });
}

template<uint32_t B>
IRS_FORCE_INLINE void UnpackVerticalDelta(const byte_type* IRS_RESTRICT in,
                                          doc_id_t prev,
                                          doc_id_t* IRS_RESTRICT out) noexcept {
  U32x8 carry = U32x8{} + prev;
  bitpack::UnpackRows<uint32_t, kLanes, B>(
    in, [&]<uint32_t S>(U32x8 gaps) IRS_FORCE_INLINE {
      ScanGaps(gaps, carry);
      simd::Store(out + S * kLanes, gaps);
    });
}

template<uint32_t B>
IRS_FORCE_INLINE void UnpackVerticalDelta16(
  const byte_type* IRS_RESTRICT in, doc_id_t prev,
  doc_id_t* IRS_RESTRICT out) noexcept {
  U32x16 carry = U32x16{} + prev;
  U32x8 low{};
  bitpack::UnpackRows<uint32_t, kLanes, B>(
    in, [&]<uint32_t S>(U32x8 v) IRS_FORCE_INLINE {
      if constexpr (S % 2 == 0) {
        low = v;
      } else {
        U32x16 gaps = __builtin_shufflevector(low, v, 0, 1, 2, 3, 4, 5, 6, 7, 8,
                                              9, 10, 11, 12, 13, 14, 15);
        ScanBlockGaps(gaps, carry);
        simd::Store(out + (S - 1) * kLanes, gaps);
      }
    });
}

template<uint32_t B>
IRS_FORCE_INLINE void UnpackTwoWindows(const byte_type* IRS_RESTRICT in,
                                       U32x16& out) noexcept {
  constexpr uint32_t kValues = 2 * bitpack::kWindow;
  constexpr uint32_t kMask = bitpack::LowMask<uint32_t, B>();
  if constexpr (bitpack::kWholeLanes<B, uint32_t>) {
    out = __builtin_convertvector(
      simd::Load<simd::Vec<bitpack::WholeLane<B>, kValues>>(in), U32x16);
  } else if constexpr (kValues * B <= 8 * sizeof(uint32_t)) {
    using Word = bitpack::StepWord<kValues * B / 8, uint32_t>;
    constexpr auto kStarts = bitpack::LaneValues<uint32_t, sizeof(U32x16)>(
      [](uint32_t k) { return k * B; });
    Word word;
    std::memcpy(&word, in, sizeof(word));
    out = __builtin_bit_cast(
      U32x16, simd::Vec<Word, sizeof(U32x16) / sizeof(Word)>{} + word);
    out = (out >> kStarts) & kMask;
  } else {
    out =
      __builtin_shufflevector(bitpack::UnpackLanes<B, uint32_t>(in),
                              bitpack::UnpackLanes<B, uint32_t>(in + B), 0, 1,
                              2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);
  }
}

template<uint32_t B>
IRS_FORCE_INLINE void UnpackHorizontalDelta16(
  const byte_type* IRS_RESTRICT in, uint32_t len, doc_id_t prev,
  doc_id_t* IRS_RESTRICT out) noexcept {
  static_assert(0 < B && B <= kMaxWholeWindowWidth);
  const auto one = [&](uint32_t i, U32x8 carry) IRS_FORCE_INLINE {
    auto gaps = bitpack::UnpackLanes<B, uint32_t>(in + i * B / 8);
    ScanGaps(gaps, carry);
    simd::Store(out + i, gaps);
  };
  if (len <= bitpack::kWindow) [[likely]] {
    one(0, U32x8{} + prev);
    return;
  }
  U32x16 carry = U32x16{} + prev;
  const auto two = [&](uint32_t i) IRS_FORCE_INLINE {
    U32x16 gaps;
    UnpackTwoWindows<B>(in + i * B / 8, gaps);
    ScanGaps(gaps, carry);
    simd::Store(out + i, gaps);
  };
  two(0);
  if (len <= 2 * bitpack::kWindow) [[likely]] {
    return;
  }
  uint32_t i = 2 * bitpack::kWindow;
#pragma clang loop unroll(disable)
  for (; i + bitpack::kWindow < len; i += 2 * bitpack::kWindow) {
    two(i);
  }
  if (i < len) {
    one(i, U32x8{} + carry[0]);
  }
}

inline IRS_FORCE_INLINE void ScanDocs16(doc_id_t* docs,
                                        doc_id_t prev) noexcept {
  U32x16 carry = U32x16{} + prev;
  for (uint32_t i = 0; i != kBlock; i += 16) {
    U32x16 v;
    std::memcpy(&v, docs + i, sizeof(v));
    ScanBlockGaps(v, carry);
    simd::Store(docs + i, v);
  }
}

}  // namespace irs::block_codec
