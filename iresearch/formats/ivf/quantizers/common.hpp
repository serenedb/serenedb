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

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <memory>
#include <span>
#include <vector>

#if defined(__x86_64__)
#include <immintrin.h>
#endif

#include "iresearch/formats/ivf/quantizer.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

namespace irs::quantizers {

inline std::span<const byte_type> FloatSpan(std::span<const float> v) noexcept {
  return {reinterpret_cast<const byte_type*>(v.data()),
          v.size() * sizeof(float)};
}

inline constexpr size_t kFastScanBbs = 32;
inline constexpr size_t kFastScanQueries = 2;

inline constexpr size_t kFastScanBits = 4;

inline constexpr size_t kFastScanKsub = size_t{1} << kFastScanBits;

inline size_t FastScanNsq(size_t m) noexcept { return m + (m & 1); }

inline constexpr int64_t kIvfRotationSeed = 0x5a17b17c5eed5eedULL;

inline uint32_t RotatedDim(uint32_t d) noexcept {
  return std::max<uint32_t>(kFastScanBits, std::bit_ceil(d));
}

// In-place Fast Walsh-Hadamard transform; len must be a power of two.
inline void Fwht(float* a, uint32_t len) noexcept {
  if (len >= 8) {
    for (uint32_t i = 0; i < len; i += 8) {
      auto v = simd::Load<simd::F32x8>(a + i);
      auto s = __builtin_shufflevector(v, v, 1, 0, 3, 2, 5, 4, 7, 6);
      v = __builtin_shufflevector(v + s, s - v, 0, 9, 2, 11, 4, 13, 6, 15);
      s = __builtin_shufflevector(v, v, 2, 3, 0, 1, 6, 7, 4, 5);
      v = __builtin_shufflevector(v + s, s - v, 0, 1, 10, 11, 4, 5, 14, 15);
      s = __builtin_shufflevector(v, v, 4, 5, 6, 7, 0, 1, 2, 3);
      v = __builtin_shufflevector(v + s, s - v, 0, 1, 2, 3, 12, 13, 14, 15);
      simd::Store(a + i, v);
    }
    for (uint32_t h = 8; h < len; h <<= 1) {
      for (uint32_t i = 0; i < len; i += h << 1) {
        for (uint32_t j = i; j < i + h; j += 8) {
          const auto x = simd::Load<simd::F32x8>(a + j);
          const auto y = simd::Load<simd::F32x8>(a + j + h);
          simd::Store(a + j, x + y);
          simd::Store(a + j + h, x - y);
        }
      }
    }
    return;
  }
  for (uint32_t h = 1; h < len; h <<= 1) {
    for (uint32_t i = 0; i < len; i += (h << 1)) {
      for (uint32_t j = i; j < i + h; ++j) {
        const float x = a[j];
        const float y = a[j + h];
        a[j] = x + y;
        a[j + h] = x - y;
      }
    }
  }
}

inline void RotateInto(const float* signs, const float* in, float* out,
                       uint32_t d, uint32_t rotated_d) noexcept {
  for (uint32_t i = 0; i < d; ++i) {
    out[i] = in[i] * signs[i];
  }
  for (uint32_t i = d; i < rotated_d; ++i) {
    out[i] = 0.f;
  }
  Fwht(out, rotated_d);
  const float scale = 1.f / std::sqrt(static_cast<float>(rotated_d));
  for (uint32_t i = 0; i < rotated_d; ++i) {
    out[i] *= scale;
  }
}

template<typename H>
H ReadPodHeader(std::span<const byte_type> in) noexcept {
  H h{};
  if (in.size() >= sizeof(H)) {
    std::memcpy(&h, in.data(), sizeof(H));
  }
  return h;
}

inline constexpr uint32_t kTurboQuantLutChunk = 256;

template<typename Codebook, typename Reader>
std::unique_ptr<QuantizerReader> MakeReaderT(const Codebook* self) {
  return std::make_unique<Reader>(
    std::static_pointer_cast<const Codebook>(self->shared_from_this()));
}

template<typename Stats, typename Codebook, typename... Args>
std::shared_ptr<const QuantizerCodebook> MakeCodebookT(
  const Stats* self, std::span<const float> query, Args... args) {
  return std::make_shared<const Codebook>(
    std::static_pointer_cast<const Stats>(self->shared_from_this()), query,
    args...);
}

template<typename Codebook, typename... Args>
const Codebook* KeyOwnCodebook(std::unique_ptr<Codebook>& own,
                               const Codebook& shared,
                               std::span<const float> query, Args... args) {
  if (own) {
    own->Rekey(query);
  } else {
    own = std::make_unique<Codebook>(shared.StatsPtr(), query, args...);
  }
  return own.get();
}

struct BlockRows {
  const byte_type* base;
  size_t stride;

  IRS_FORCE_INLINE const byte_type* operator()(size_t i) const noexcept {
    return base + i * stride;
  }

  BlockRows From(size_t first) const noexcept {
    return {base + first * stride, stride};
  }
};

struct GatheredRows {
  const byte_type* base;
  size_t stride;
  const uint32_t* ids;

  IRS_FORCE_INLINE const byte_type* operator()(size_t i) const noexcept {
    return base + size_t{ids[i]} * stride;
  }

  GatheredRows From(size_t first) const noexcept {
    return {base, stride, ids + first};
  }
};

template<typename Score>
IRS_FORCE_INLINE void ScoreBlockRows(std::span<const byte_type> block,
                                     size_t record_size, score_t* out,
                                     Score&& score) {
  SDB_ASSERT(block.size() % record_size == 0);
  const size_t n = block.size() / record_size;
  for (size_t i = 0; i < n; ++i) {
    out[i] = score(block.data() + i * record_size);
  }
}

struct FastScanChunk {
  uint32_t m;
  uint32_t nsq;
  uint32_t code_off;
  uint32_t lut_off;
};

inline std::vector<FastScanChunk> MakeFastScanChunks(uint32_t m) {
  std::vector<FastScanChunk> out;
  out.reserve((m + kTurboQuantLutChunk - 1) / kTurboQuantLutChunk);
  uint32_t code_off = 0;
  uint32_t lut_off = 0;
  for (uint32_t off = 0; off < m; off += kTurboQuantLutChunk) {
    FastScanChunk c;
    c.m = std::min<uint32_t>(kTurboQuantLutChunk, m - off);
    c.nsq = static_cast<uint32_t>(FastScanNsq(c.m));
    c.code_off = code_off;
    c.lut_off = lut_off;
    code_off += static_cast<uint32_t>(kFastScanBbs) * c.nsq / 2;
    lut_off += c.nsq * static_cast<uint32_t>(kFastScanKsub);
    out.push_back(c);
  }
  return out;
}

class FastScanLut {
 public:
  void Build(const float* table, std::span<const FastScanChunk> chunks,
             size_t ksub);

  void Build(const float* table, size_t m, size_t ksub) {
    const FastScanChunk c{.m = static_cast<uint32_t>(m),
                          .nsq = static_cast<uint32_t>(FastScanNsq(m)),
                          .code_off = 0,
                          .lut_off = 0};
    Build(table, {&c, 1}, ksub);
  }

  const uint8_t* Packed() const noexcept { return _packed.data(); }

  float Decode(size_t c, uint16_t accu) const noexcept {
    return static_cast<float>(accu) * _step[c] + _bias[c];
  }
  float Decode(uint16_t accu) const noexcept { return Decode(0, accu); }

  float Step(size_t c) const noexcept { return _step[c]; }

 private:
  ScratchVector<uint8_t> _packed;
  std::vector<float> _step;
  std::vector<float> _bias;
};

void SetPackedNibble(uint8_t* data, uint8_t code, size_t vector_id,
                     size_t sq) noexcept;

void AccumulateFastScan(const uint8_t* codes, const uint8_t* lut, size_t nsq,
                        uint16_t* accu) noexcept;

void AccumulateFastScan(const uint8_t* codes,
                        std::span<const uint8_t* const> luts, size_t nsq,
                        uint16_t* accu) noexcept;

class JointFastScan {
 public:
  template<typename LutOf>
  void Start(std::span<QuantizerReader* const> readers, LutOf lut_of) {
    _luts.clear();
    for (const auto* reader : readers) {
      _luts.push_back(lut_of(*reader).Packed());
    }
  }

  template<typename Finish>
  void Score(std::span<const byte_type> block, size_t group_bytes, size_t nsq,
             Finish finish) {
    SDB_ASSERT(block.size() % group_bytes == 0);
    std::array<uint16_t, kFastScanQueries * kFastScanBbs> accu;
    for (size_t first = 0; first < _luts.size(); first += kFastScanQueries) {
      const auto luts = std::span{_luts}.subspan(
        first, std::min(kFastScanQueries, _luts.size() - first));
      for (size_t off = 0, row = 0; off < block.size();
           off += group_bytes, row += kFastScanBbs) {
        const byte_type* codes = block.data() + off;
        AccumulateFastScan(codes, luts, nsq, accu.data());
        for (size_t q = 0; q < luts.size(); ++q) {
          finish(first + q, codes, accu.data() + q * kFastScanBbs, row);
        }
      }
    }
  }

 private:
  std::vector<const uint8_t*> _luts;
};

inline constexpr size_t kGatherAhead = 4;
inline constexpr uintptr_t kCacheLine = 64;
inline constexpr size_t kGatherLines = 36;

template<typename Score, typename Score4 = std::nullptr_t>
void ScoreGatheredRows(const byte_type* base, uint32_t record_size,
                       std::span<const uint32_t> ids, score_t* out,
                       Score&& score, Score4&& score4 = nullptr) {
  const size_t n = ids.size();
  const size_t ahead = std::clamp<size_t>(
    kGatherLines * kCacheLine / std::max<size_t>(record_size, 1), 1,
    kGatherAhead);
  const GatheredRows row{base, record_size, ids.data()};
  for (size_t i = 0; i < n; ++i) {
    __builtin_prefetch(row(i), 0, 3);
    __builtin_prefetch(row(i) + record_size - 1, 0, 3);
  }
  const auto rest = [&](size_t i) {
    const auto begin = reinterpret_cast<uintptr_t>(row(i));
    const auto last = (begin + record_size - 1) & ~(kCacheLine - 1);
    for (auto p = (begin | (kCacheLine - 1)) + 1; p < last; p += kCacheLine) {
      __builtin_prefetch(reinterpret_cast<const void*>(p), 0, 3);
    }
  };
  for (size_t i = 0; i < std::min(n, ahead); ++i) {
    rest(i);
  }
  size_t i = 0;
  if constexpr (!std::is_same_v<std::decay_t<Score4>, std::nullptr_t>) {
    for (; i + 4 <= n; i += 4) {
      for (size_t k = i; k < i + 4; ++k) {
        if (k + ahead < n) {
          rest(k + ahead);
        }
      }
      const byte_type* rows[4] = {row(i), row(i + 1), row(i + 2), row(i + 3)};
      score4(rows, out + i);
    }
  }
  for (; i < n; ++i) {
    if (i + ahead < n) {
      rest(i + ahead);
    }
    out[i] = score(row(i));
  }
}

#if defined(__x86_64__)
IRS_TARGET_AVX512_VPOPCNTDQ inline uint32_t BqXorPopcount512(
  const uint8_t* a, const uint8_t* b, uint32_t bytes) noexcept {
  __m512i acc = _mm512_setzero_si512();
  for (uint32_t p = 0; p < bytes; p += 64) {
    const __mmask64 live =
      bytes - p >= 64 ? ~__mmask64{0} : (__mmask64{1} << (bytes - p)) - 1;
    const __m512i x = _mm512_maskz_loadu_epi8(live, a + p);
    const __m512i y = _mm512_maskz_loadu_epi8(live, b + p);
    acc = _mm512_add_epi64(acc, _mm512_popcnt_epi64(_mm512_xor_si512(x, y)));
  }
  return static_cast<uint32_t>(_mm512_reduce_add_epi64(acc));
}

IRS_TARGET_AVX512_VNNI inline int32_t BitPlaneSum512(const uint8_t* bits,
                                                     uint32_t bytes,
                                                     const int8_t* q) noexcept {
  const __m512i ones = _mm512_set1_epi8(1);
  std::array<__m512i, 4> acc{};
  uint32_t p = 0;
  size_t k = 0;
  for (; p + 8 <= bytes; p += 8, ++k) {
    uint64_t word = 0;
    std::memcpy(&word, bits + p, sizeof(word));
    acc[k & 3] = _mm512_dpbusd_epi32(
      acc[k & 3], ones, _mm512_maskz_loadu_epi8(word, q + size_t{p} * 8));
  }
  if (p < bytes) {
    uint64_t word = 0;
    std::memcpy(&word, bits + p, bytes - p);
    acc[k & 3] = _mm512_dpbusd_epi32(
      acc[k & 3], ones, _mm512_maskz_loadu_epi8(word, q + size_t{p} * 8));
  }
  return _mm512_reduce_add_epi32(_mm512_add_epi32(
    _mm512_add_epi32(acc[0], acc[1]), _mm512_add_epi32(acc[2], acc[3])));
}
#endif

inline uint32_t BqXorPopcount(const uint8_t* a, const uint8_t* b,
                              uint32_t bytes) noexcept {
#if defined(__x86_64__)
  if (HasAvx512Vpopcntdq()) {
    return BqXorPopcount512(a, b, bytes);
  }
#endif
  uint32_t count = 0;
  uint32_t p = 0;
  for (; p + 8 <= bytes; p += 8) {
    uint64_t x = 0;
    uint64_t y = 0;
    std::memcpy(&x, a + p, sizeof(x));
    std::memcpy(&y, b + p, sizeof(y));
    count += static_cast<uint32_t>(std::popcount(x ^ y));
  }
  for (; p < bytes; ++p) {
    count +=
      static_cast<uint32_t>(std::popcount(static_cast<uint32_t>(a[p] ^ b[p])));
  }
  return count;
}

template<typename Dots>
IRS_FORCE_INLINE int32_t BitPlaneSumOf(const uint8_t* bits, uint32_t bytes,
                                       const int8_t* q) noexcept {
  constexpr simd::U8x32 kReplicate = {0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1,
                                      1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2,
                                      2, 2, 3, 3, 3, 3, 3, 3, 3, 3};
  constexpr auto kSelect =
    std::bit_cast<simd::U8x32>(simd::U64x4{} + uint64_t{0x8040201008040201ULL});
  const auto set = [](simd::U8x16 table, simd::U8x32 index) IRS_FORCE_INLINE {
    return __builtin_elementwise_min(simd::Lookup16(table, index) & kSelect,
                                     simd::U8x32{} + 1);
  };
  simd::I32x8 acc{};
  uint32_t p = 0;
  const uint32_t whole = bytes & ~15U;
  while (p < whole) {
    const uint32_t end = std::min(whole, p + 256);
    typename Dots::template Sums<32> sums{};
    for (; p < end; p += 16) {
      const auto v = simd::Load<simd::U8x16>(bits + p);
      for (uint8_t g = 0; g != 4; ++g) {
        sums = Dots::template MulAdd<32>(
          sums, set(v, kReplicate + static_cast<uint8_t>(4 * g)),
          simd::Load<simd::I8x32>(q + (size_t{p} + 4 * g) * 8));
      }
    }
    acc += Dots::template Widen<32>(sums);
  }
  for (; p + 4 <= bytes; p += 4) {
    uint32_t word = 0;
    std::memcpy(&word, bits + p, sizeof(word));
    acc += Dots::template Widen<32>(Dots::template MulAdd<32>(
      {}, set(std::bit_cast<simd::U8x16>(simd::U32x4{} + word), kReplicate),
      simd::Load<simd::I8x32>(q + size_t{p} * 8)));
  }
  int32_t sum = simd::ReduceAdd(acc);
  for (; p < bytes; ++p) {
    for (uint32_t t = 0; t < 8; ++t) {
      if (((bits[p] >> t) & 1U) != 0) {
        sum += q[size_t{p} * 8 + t];
      }
    }
  }
  return sum;
}

#ifdef IRS_DOTPROD_DISPATCH
IRS_TARGET_DOTPROD inline int32_t BitPlaneSumDotprod(const uint8_t* bits,
                                                     uint32_t bytes,
                                                     const int8_t* q) noexcept {
  return BitPlaneSumOf<simd::QuadDots>(bits, bytes, q);
}
#endif

inline int32_t BitPlaneSum(const uint8_t* bits, uint32_t bytes,
                           const int8_t* q) noexcept {
#if defined(__x86_64__)
  if (HasAvx512Vnni()) {
    return BitPlaneSum512(bits, bytes, q);
  }
#elif defined(IRS_DOTPROD_DISPATCH)
  if (HasDotprod()) {
    return BitPlaneSumDotprod(bits, bytes, q);
  }
#endif
  return BitPlaneSumOf<simd::Dots>(bits, bytes, q);
}

template<typename B>
inline int32_t ByteDotPortable(const uint8_t* a, const B* b,
                               uint32_t d) noexcept {
  static_assert(sizeof(B) == 1);
  simd::I32x8 acc{};
  uint32_t i = 0;
  for (; i + 16 <= d; i += 16) {
    acc = simd::DotI16<16>(
      acc,
      __builtin_convertvector(simd::Load<simd::U8x16>(a + i), simd::I16x16),
      __builtin_convertvector(simd::Load<simd::Vec<B, 16>>(b + i),
                              simd::I16x16));
  }
  int32_t sum = simd::ReduceAdd(acc);
  for (; i < d; ++i) {
    sum += int32_t{a[i]} * b[i];
  }
  return sum;
}

#if defined(__aarch64__)
IRS_TARGET_I8MM inline int32_t ByteDotI8mm(const uint8_t* a, const int8_t* b,
                                           uint32_t d) noexcept {
  int32x4_t acc0 = vdupq_n_s32(0);
  int32x4_t acc1 = vdupq_n_s32(0);
  uint32_t i = 0;
  for (; i + 32 <= d; i += 32) {
    acc0 = vusdotq_s32(acc0, vld1q_u8(a + i), vld1q_s8(b + i));
    acc1 = vusdotq_s32(acc1, vld1q_u8(a + i + 16), vld1q_s8(b + i + 16));
  }
  if (i + 16 <= d) {
    acc0 = vusdotq_s32(acc0, vld1q_u8(a + i), vld1q_s8(b + i));
    i += 16;
  }
  int32_t sum = vaddvq_s32(vaddq_s32(acc0, acc1));
  for (; i < d; ++i) {
    sum += int32_t{a[i]} * b[i];
  }
  return sum;
}

IRS_TARGET_DOTPROD inline int32_t ByteDotDotprod(const uint8_t* a,
                                                 const uint8_t* b,
                                                 uint32_t d) noexcept {
  uint32x4_t acc0 = vdupq_n_u32(0);
  uint32x4_t acc1 = vdupq_n_u32(0);
  uint32_t i = 0;
  for (; i + 32 <= d; i += 32) {
    acc0 = vdotq_u32(acc0, vld1q_u8(a + i), vld1q_u8(b + i));
    acc1 = vdotq_u32(acc1, vld1q_u8(a + i + 16), vld1q_u8(b + i + 16));
  }
  if (i + 16 <= d) {
    acc0 = vdotq_u32(acc0, vld1q_u8(a + i), vld1q_u8(b + i));
    i += 16;
  }
  auto sum = static_cast<int32_t>(vaddvq_u32(vaddq_u32(acc0, acc1)));
  for (; i < d; ++i) {
    sum += int32_t{a[i]} * b[i];
  }
  return sum;
}
#endif

inline int32_t ByteDot(const uint8_t* a, const int8_t* b, uint32_t d) noexcept {
#if defined(__aarch64__)
  if (HasI8mm()) {
    return ByteDotI8mm(a, b, d);
  }
#endif
  return ByteDotPortable(a, b, d);
}

inline int32_t ByteDot(const uint8_t* a, const uint8_t* b,
                       uint32_t d) noexcept {
#if defined(__aarch64__)
  if (HasDotprod()) {
    return ByteDotDotprod(a, b, d);
  }
#endif
  return ByteDotPortable(a, b, d);
}

template<typename Row>
void PackFastScanRows(Row row, size_t count, size_t code_off, size_t nsq,
                      uint8_t* blocks) {
  static_assert(std::endian::native == std::endian::little);
  SDB_ASSERT(count <= kFastScanBbs);
  static constexpr uint8_t kPerm[16] = {0, 8,  1, 9,  2, 10, 3, 11,
                                        4, 12, 5, 13, 6, 14, 7, 15};
  std::array<uint8_t, kFastScanBbs> c;
  std::fill(c.begin() + count, c.end(), uint8_t{0});
  uint8_t* dst = blocks;
  for (size_t sq = 0; sq < nsq; sq += 2) {
    for (size_t k = 0; k < count; ++k) {
      c[k] = row(k)[code_off + sq / 2];
    }
    for (size_t j = 0; j < 16; ++j) {
      const uint8_t lo = c[kPerm[j]];
      const uint8_t hi = c[kPerm[j] + 16];
      dst[j] = static_cast<uint8_t>((lo & 15) | ((hi & 15) << 4));
      dst[j + 16] = static_cast<uint8_t>((lo >> 4) | ((hi >> 4) << 4));
    }
    dst += kFastScanBbs;
  }
}

inline void SetNibble(uint8_t* code, uint32_t sq, uint8_t nib) noexcept {
  uint8_t& dst = code[sq >> 1];
  dst = static_cast<uint8_t>((sq & 1) != 0 ? dst | (nib << 4) : dst | nib);
}

inline uint8_t GetNibble(const uint8_t* code, uint32_t sq) noexcept {
  const uint8_t byte = code[sq >> 1];
  return static_cast<uint8_t>((sq & 1) != 0 ? byte >> 4 : byte & 0x0F);
}

inline void RotateBack(const float* signs, const float* in, float* out,
                       uint32_t d, uint32_t rotated_d,
                       std::vector<float>& scratch) {
  scratch.assign(in, in + rotated_d);
  Fwht(scratch.data(), rotated_d);
  const float scale = 1.f / std::sqrt(static_cast<float>(rotated_d));
  for (uint32_t i = 0; i < d; ++i) {
    out[i] = scratch[i] * scale * signs[i];
  }
}

inline bool BqBit(const uint8_t* bits, uint32_t i) noexcept {
  return ((bits[i / 8] >> (i % 8)) & 1U) != 0;
}

template<template<VectorMetric> typename Writer, typename... Args>
std::unique_ptr<QuantizerWriter> MakeWriterWithMetric(VectorMetric metric,
                                                      Args&&... args) {
  return Resolve<QuantMetricAxis>(
    metric, [&]<VectorMetric M> -> std::unique_ptr<QuantizerWriter> {
      return std::make_unique<Writer<M>>(std::forward<Args>(args)...);
    });
}

template<template<VectorMetric> typename Stats, typename... Args>
std::shared_ptr<const QuantizerStats> MakeStatsWithMetric(VectorMetric metric,
                                                          Args&&... args) {
  return Resolve<QuantMetricAxis>(
    metric, [&]<VectorMetric M> -> std::shared_ptr<const QuantizerStats> {
      return std::make_shared<const Stats<M>>(std::forward<Args>(args)...);
    });
}

std::unique_ptr<QuantizerWriter> MakePanoramaWriter(uint32_t d,
                                                    VectorMetric metric);
std::shared_ptr<const QuantizerStats> MakePanoramaStats(
  VectorMetric metric, uint32_t d, std::span<const byte_type> blob);

std::unique_ptr<QuantizerWriter> MakeScalarWriter(uint32_t d,
                                                  VectorQuantization quant);
std::shared_ptr<const QuantizerStats> MakeScalarStats(
  VectorMetric metric, uint32_t d, VectorQuantization quant,
  std::span<const byte_type> stats);

std::unique_ptr<QuantizerWriter> MakePqWriter(VectorMetric metric, uint32_t d,
                                              uint32_t pq_m, uint32_t pq_niter,
                                              bool row_major);
std::shared_ptr<const QuantizerStats> MakePqStats(
  VectorMetric metric, uint32_t d, std::span<const byte_type> stats,
  bool row_major);

std::unique_ptr<QuantizerWriter> MakeTurboQuantWriter(VectorMetric metric,
                                                      uint32_t d,
                                                      uint32_t nb_bits,
                                                      bool half_bit,
                                                      bool row_major);
std::shared_ptr<const QuantizerStats> MakeTurboQuantStats(
  VectorMetric metric, uint32_t d, std::span<const byte_type> stats,
  bool row_major);

std::unique_ptr<QuantizerWriter> MakeRaBitQWriter(VectorMetric metric,
                                                  uint32_t d, uint32_t nb_bits,
                                                  bool row_major);
std::shared_ptr<const QuantizerStats> MakeRaBitQStats(
  VectorMetric metric, uint32_t d, std::span<const byte_type> stats,
  bool row_major);

std::unique_ptr<QuantizerWriter> MakeBinaryWriter(VectorMetric metric,
                                                  uint32_t d, uint32_t nb_bits,
                                                  bool half_bit,
                                                  uint32_t query_bits);
std::shared_ptr<const QuantizerStats> MakeBinaryStats(
  VectorMetric metric, uint32_t d, std::span<const byte_type> stats);

std::unique_ptr<QuantizerWriter> MakeOsqWriter(VectorMetric metric, uint32_t d,
                                               uint32_t nb_bits,
                                               uint32_t query_bits);
std::shared_ptr<const QuantizerStats> MakeOsqStats(
  VectorMetric metric, uint32_t d, std::span<const byte_type> stats);

}  // namespace irs::quantizers
