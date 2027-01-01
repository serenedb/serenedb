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

#include "iresearch/formats/ivf/quantizers/scalar_codec.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstring>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wpsabi"

namespace irs::quantizers {
namespace {

using enum VectorQuantization;

constexpr bool IsUniform(VectorQuantization q) noexcept {
  return q == USQ8 || q == USQ4;
}

constexpr bool IsByte(VectorQuantization q) noexcept {
  return q == SQ8 || q == USQ8;
}

constexpr bool IsNibble(VectorQuantization q) noexcept {
  return q == SQ4 || q == USQ4;
}

constexpr bool IsHalf(VectorQuantization q) noexcept {
  return q == FP16 || q == BF16;
}

constexpr VectorQuantization CodesOf(VectorQuantization q) noexcept {
  if (IsByte(q)) {
    return SQ8;
  }
  return IsNibble(q) ? SQ4 : q;
}

using ScalarQuantAxis = ArrayAxis<std::array{SQ8, SQ4, USQ8, USQ4, FP16, BF16}>;

constexpr size_t kJointQueries = 4;
constexpr size_t kTileCodes = 8;
constexpr size_t kWeightPad = 16;
constexpr size_t kRowsAhead = 8;
constexpr size_t kPrefetchBytes = 128;

using RestAxis = ArrayAxis<std::array<size_t, kJointQueries>{0, 1, 2, 3}>;

uint16_t Load16(const uint8_t* code, size_t i) noexcept {
  uint16_t v;
  std::memcpy(&v, code + 2 * i, sizeof(v));
  return v;
}

float DecodeHalf(VectorQuantization q, uint16_t v) noexcept {
  if (q == FP16) {
    return static_cast<float>(std::bit_cast<_Float16>(v));
  }
  return std::bit_cast<float>(uint32_t{v} << 16);
}

uint8_t Nibble(const uint8_t* code, size_t i) noexcept {
  return (code[i / 2] >> ((i & 1) << 2)) & 0xf;
}

float NormalizedComponent(VectorQuantization q, const uint8_t* code,
                          size_t i) noexcept {
  if (IsByte(q)) {
    return (code[i] + 0.5f) / 255.0f;
  }
  return (Nibble(code, i) + 0.5f) / 15.0f;
}

template<size_t W>
IRS_FORCE_INLINE simd::Vec<uint8_t, W> UnpackNibbles(
  const uint8_t* packed) noexcept {
  using B = simd::Vec<uint8_t, W / 2>;
  using Word = std::conditional_t<W == 16, uint64_t, uint32_t>;
  constexpr auto kLow = static_cast<Word>(0x0F0F0F0F0F0F0F0FULL);
  Word raw;
  std::memcpy(&raw, packed, sizeof(raw));
  const auto lo = std::bit_cast<B>(static_cast<Word>(raw & kLow));
  const auto hi = std::bit_cast<B>(static_cast<Word>((raw >> 4) & kLow));
  return [&]<size_t... I>(std::index_sequence<I...>) {
    return __builtin_shufflevector(lo, hi, (I / 2 + (I % 2) * (W / 2))...);
  }(std::make_index_sequence<W>{});
}

template<VectorQuantization Q, typename F>
IRS_FORCE_INLINE F LoadCodes(const uint8_t* code, size_t i) noexcept {
  constexpr size_t kN = simd::kLanes<F>;
  if constexpr (kN == 4 && !IsHalf(Q)) {
    constexpr uint8_t kNo = 0xFF;
    constexpr uint8_t kStep = IsByte(Q) ? 1 : 0;
    constexpr simd::U8x16 kIndex{
      0,         kNo, kNo, kNo, kStep,         kNo, kNo, kNo,
      1 + kStep, kNo, kNo, kNo, 1 + 2 * kStep, kNo, kNo, kNo,
    };
    std::conditional_t<IsByte(Q), uint32_t, uint16_t> packed;
    std::memcpy(&packed, code + (IsByte(Q) ? i : i / 2), sizeof(packed));
    auto lanes = std::bit_cast<simd::U32x4>(simd::Lookup16(
      std::bit_cast<simd::U8x16>(simd::U32x4{packed}), Opaque(kIndex)));
    if constexpr (IsNibble(Q)) {
      lanes = (lanes >> simd::U32x4{0, 4, 0, 4}) & 0xF;
    }
    return __builtin_convertvector(lanes, F);
  } else if constexpr (IsByte(Q)) {
    return __builtin_convertvector(simd::Load<simd::Vec<uint8_t, kN>>(code + i),
                                   F);
  } else if constexpr (IsNibble(Q)) {
    return __builtin_convertvector(UnpackNibbles<kN>(code + i / 2), F);
  } else if constexpr (Q == FP16) {
    return __builtin_convertvector(
      std::bit_cast<simd::Vec<_Float16, kN>>(
        simd::Load<simd::Vec<uint16_t, kN>>(code + 2 * i)),
      F);
  } else {
    const auto bits =
      __builtin_convertvector(simd::Load<simd::Vec<uint16_t, kN>>(code + 2 * i),
                              simd::Vec<uint32_t, kN>);
    return std::bit_cast<F>(bits << 16);
  }
}

template<VectorQuantization Q, typename F>
IRS_FORCE_INLINE F LoadTail(const uint8_t* code, size_t i, size_t d) noexcept {
  const size_t rest = d - i;
  uint8_t bytes[2 * simd::kLanes<F>] = {};
  if constexpr (IsByte(Q)) {
    std::memcpy(bytes, code + i, rest);
  } else if constexpr (IsNibble(Q)) {
    std::memcpy(bytes, code + i / 2, (rest + 1) / 2);
    if (rest % 2 != 0) {
      bytes[rest / 2] &= 0x0F;
    }
  } else {
    std::memcpy(bytes, code + 2 * i, 2 * rest);
  }
  return LoadCodes<Q, F>(bytes, 0);
}

template<bool kGathered>
struct RowsOf {
  ScalarRows rows;
  size_t n;

  IRS_FORCE_INLINE const uint8_t* operator()(size_t i) const noexcept {
    return rows.base + (kGathered ? size_t{rows.ids[i]} : i) * rows.stride;
  }

  IRS_FORCE_INLINE void Prefetch(size_t i) const noexcept {
    if (i >= n) {
      return;
    }
    const auto* row = (*this)(i);
    for (size_t off = 0; off < std::min(rows.stride, kPrefetchBytes);
         off += 64) {
      __builtin_prefetch(row + off, 0, 1);
    }
  }
};

template<VectorQuantization Q, bool L2, typename F, size_t NQ, size_t NC>
IRS_FORCE_INLINE void ScoreTile(const ScalarWeights* const* w,
                                const uint8_t* const* codes, size_t d,
                                float* out, size_t stride) noexcept {
  constexpr size_t kN = simd::kLanes<F>;
  constexpr size_t kSteps = NQ == 1 && kN == 4 ? 4 : 1;
  constexpr bool kDistance = L2 && IsHalf(Q);
  constexpr bool kSquares = L2 && IsUniform(Q);
  constexpr bool kFolded = L2 && !IsHalf(Q) && !IsUniform(Q);
  const float* b = w[0]->b.data();
  F acc[NQ][NC] = {};
  F squares[NC] = {};
  const auto step = [&](size_t i, const F* c) IRS_FORCE_INLINE {
    if constexpr (kSquares) {
      for (size_t k = 0; k < NC; ++k) {
        squares[k] += c[k] * c[k];
      }
    }
    for (size_t q = 0; q < NQ; ++q) {
      const F va = simd::Load<F>(w[q]->a.data() + i);
      for (size_t k = 0; k < NC; ++k) {
        if constexpr (kDistance) {
          const F t = va - c[k];
          acc[q][k] += t * t;
        } else if constexpr (kFolded) {
          const F t = va + simd::Load<F>(b + i) * c[k];
          acc[q][k] += t * c[k];
        } else {
          acc[q][k] += va * c[k];
        }
      }
    }
  };
  size_t i = 0;
  const auto scan = [&]<size_t Steps> IRS_FORCE_INLINE {
    for (; i + Steps * kN <= d; i += Steps * kN) {
      F c[Steps][NC];
      for (size_t k = 0; k < NC; ++k) {
        for (size_t s = 0; s < Steps; ++s) {
          c[s][k] = LoadCodes<Q, F>(codes[k], i + s * kN);
        }
      }
      for (size_t s = 0; s < Steps; ++s) {
        step(i + s * kN, c[s]);
      }
    }
  };
  if constexpr (kSteps != 1) {
    scan.template operator()<kSteps>();
  }
  scan.template operator()<1>();
  if (i < d) {
    F c[NC];
    for (size_t k = 0; k < NC; ++k) {
      c[k] = LoadTail<Q, F>(codes[k], i, d);
    }
    step(i, c);
  }
  constexpr size_t kSums = NC % 4 == 0 ? 4 : 1;
  const auto sum = [](const F* v) IRS_FORCE_INLINE {
    if constexpr (kSums == 4) {
      return simd::ReduceAdd4(v[0], v[1], v[2], v[3]);
    } else {
      return simd::ReduceAdd(v[0]);
    }
  };
  for (size_t k = 0; k < NC; k += kSums) {
    decltype(sum(squares)) shared{};
    if constexpr (kSquares) {
      shared = sum(squares + k) * w[0]->uniform_sq;
    }
    for (size_t q = 0; q < NQ; ++q) {
      auto score = sum(acc[q] + k) + w[q]->bias;
      if constexpr (kSquares) {
        score += shared;
      }
      if constexpr (L2) {
        score = -score;
      }
      std::memcpy(out + q * stride + k, &score, sizeof(score));
    }
  }
}

template<typename F, size_t NQ>
constexpr size_t CodesPerTile() noexcept {
  if constexpr (simd::kLanes<F> == 8) {
    return NQ == 1 ? 4 : 2;
  } else {
    return NQ == 1 && simd::kLanes<F> == 16 ? 8 : 4;
  }
}

template<VectorQuantization Q, bool L2, typename F, size_t NQ>
IRS_FORCE_INLINE void ScoreQueries(const ScalarWeights* const* w,
                                   const uint8_t* const* codes, size_t d,
                                   float* out, size_t stride) noexcept {
  constexpr size_t kNC = CodesPerTile<F, NQ>();
  for (size_t k = 0; k < kTileCodes; k += kNC) {
    ScoreTile<Q, L2, F, NQ, kNC>(w, codes + k, d, out + k, stride);
  }
}

template<VectorQuantization Q, bool L2, typename F>
IRS_FORCE_INLINE void ScoreRest(const ScalarWeights* w,
                                const uint8_t* const* codes, size_t d, size_t m,
                                float* out) noexcept {
  size_t k = 0;
  const auto score = [&]<size_t NC> IRS_FORCE_INLINE {
    if (k + NC <= m) {
      ScoreTile<Q, L2, F, 1, NC>(&w, codes + k, d, out + k, 0);
      k += NC;
    }
  };
  score.template operator()<4>();
  score.template operator()<2>();
  score.template operator()<1>();
}

template<VectorQuantization Q, bool L2, typename F, bool kGathered>
IRS_FORCE_INLINE void ScoreRows(std::span<const ScalarWeights* const> queries,
                                const RowsOf<kGathered>& row, float* out,
                                size_t stride) noexcept {
  const size_t n = row.n;
  const size_t d = queries.front()->d;
  const size_t joint = queries.size() / kJointQueries * kJointQueries;
  const size_t tiled = n / kTileCodes * kTileCodes;
  const uint8_t* codes[kTileCodes];
  if constexpr (kGathered) {
    for (size_t i = 0; i < kRowsAhead; ++i) {
      row.Prefetch(i);
    }
  }
  Resolve<RestAxis>(queries.size() - joint, [&]<size_t Rest> IRS_FORCE_INLINE {
    for (size_t i = 0; i < tiled; i += kTileCodes) {
      for (size_t k = 0; k < kTileCodes; ++k) {
        if constexpr (kGathered) {
          row.Prefetch(i + kRowsAhead + k);
        }
        codes[k] = row(i + k);
      }
      for (size_t q = 0; q < joint; q += kJointQueries) {
        ScoreQueries<Q, L2, F, kJointQueries>(queries.data() + q, codes, d,
                                              out + q * stride + i, stride);
      }
      if constexpr (Rest != 0) {
        ScoreQueries<Q, L2, F, Rest>(queries.data() + joint, codes, d,
                                     out + joint * stride + i, stride);
      }
    }
  });
  if (tiled == n) {
    return;
  }
  for (size_t k = 0; k < n - tiled; ++k) {
    codes[k] = row(tiled + k);
  }
  for (size_t q = 0; q < queries.size(); ++q) {
    ScoreRest<Q, L2, F>(queries[q], codes, d, n - tiled,
                        out + q * stride + tiled);
  }
}

template<VectorQuantization Q, bool L2, bool kGathered>
IRS_NO_INLINE void ScoreRowsBase(std::span<const ScalarWeights* const> queries,
                                 const RowsOf<kGathered>& row, float* out,
                                 size_t stride) noexcept {
#if defined(__x86_64__)
  ScoreRows<Q, L2, simd::F32x8>(queries, row, out, stride);
#else
  ScoreRows<Q, L2, simd::F32x4>(queries, row, out, stride);
#endif
}

#if defined(__x86_64__)
template<VectorQuantization Q, bool L2, bool kGathered>
IRS_TARGET_AVX512 void ScoreRows512(
  std::span<const ScalarWeights* const> queries, const RowsOf<kGathered>& row,
  float* out, size_t stride) noexcept {
  ScoreRows<Q, L2, simd::F32x16>(queries, row, out, stride);
}

template<bool kGathered>
IRS_TARGET_AVX512_VNNI void ScoreRowsVnni(const ScalarWeights& w,
                                          const RowsOf<kGathered>& row,
                                          float* out) noexcept {
  const int8_t* uq = w.uq.data();
  const size_t d = w.d;
  for (size_t k = 0; k < kRowsAhead; ++k) {
    row.Prefetch(k);
  }
  for (size_t k = 0; k < row.n; ++k) {
    row.Prefetch(k + kRowsAhead);
    const uint8_t* code = row(k);
    const auto bytes = simd::DotBytes(code, uq, d);
    int64_t idot = bytes.dot;
    int64_t isum = bytes.sum;
    for (size_t i = bytes.end; i < d; ++i) {
      idot += int64_t{code[i]} * int64_t{uq[i]};
      isum += int64_t{code[i]};
    }
    out[k] = static_cast<float>(idot) * w.int_dot_scale +
             static_cast<float>(isum) * w.int_sum_scale + w.bias;
  }
}
#endif

template<bool kGathered>
void ScoreFloats(std::span<const ScalarWeights* const> queries,
                 const RowsOf<kGathered>& row, float* out,
                 size_t stride) noexcept {
  const auto& w = *queries.front();
  Resolve<ScalarQuantAxis>(w.quant, [&]<VectorQuantization Q> {
    Resolve<BoolAxis>(w.l2, [&]<bool L2> {
      constexpr auto kQuant = L2 ? Q : CodesOf(Q);
#if defined(__x86_64__)
      if (HasAvx512()) {
        ScoreRows512<kQuant, L2>(queries, row, out, stride);
        return;
      }
#endif
      ScoreRowsBase<kQuant, L2>(queries, row, out, stride);
    });
  });
}

template<VectorQuantization K>
IRS_FORCE_INLINE void EncodeRows(const ScalarCodec& sq, const float* x,
                                 uint8_t* codes, size_t n) noexcept {
  const size_t d = sq.d;
  for (size_t v = 0; v < n; ++v) {
    const float* IRS_RESTRICT xv = x + v * d;
    uint8_t* IRS_RESTRICT code = codes + v * sq.code_size;
    if constexpr (IsHalf(K)) {
      for (size_t i = 0; i < d; i++) {
        uint16_t h;
        if constexpr (K == FP16) {
          h = std::bit_cast<uint16_t>(static_cast<_Float16>(xv[i]));
        } else {
          h = static_cast<uint16_t>((std::bit_cast<uint32_t>(xv[i]) + 0x8000) >>
                                    16);
        }
        std::memcpy(code + 2 * i, &h, sizeof(h));
      }
    } else {
      const float* vmin = sq.trained.data();
      const float* vdiff = vmin + (IsUniform(K) ? 1 : d);
      const auto unit = [&](size_t i) IRS_FORCE_INLINE {
        const size_t j = IsUniform(K) ? 0 : i;
        const float span = vdiff[j];
        float xi = span != 0 ? (xv[i] - vmin[j]) / span : 0.f;
        xi = !(xi >= 0) ? 0.f : xi;
        return xi > 1.0f ? 1.0f : xi;
      };
      if constexpr (IsByte(K)) {
        for (size_t i = 0; i < d; i++) {
          code[i] = static_cast<uint8_t>(static_cast<int>(255 * unit(i)));
        }
      } else {
        size_t i = 0;
        for (; i + 2 <= d; i += 2) {
          const int lo = static_cast<int>(unit(i) * 15.0);
          const int hi = static_cast<int>(unit(i + 1) * 15.0);
          code[i / 2] = static_cast<uint8_t>(lo | (hi << 4));
        }
        if (i < d) {
          code[i / 2] = static_cast<uint8_t>(static_cast<int>(unit(i) * 15.0));
        }
      }
    }
  }
}

IRS_FORCE_INLINE void EncodeOf(const ScalarCodec& sq, const float* x,
                               uint8_t* codes, size_t n) noexcept {
  switch (sq.quant) {
    case SQ8:
      return EncodeRows<SQ8>(sq, x, codes, n);
    case SQ4:
      return EncodeRows<SQ4>(sq, x, codes, n);
    case USQ8:
      return EncodeRows<USQ8>(sq, x, codes, n);
    case USQ4:
      return EncodeRows<USQ4>(sq, x, codes, n);
    case FP16:
      return EncodeRows<FP16>(sq, x, codes, n);
    case BF16:
      return EncodeRows<BF16>(sq, x, codes, n);
    default:
      SDB_UNREACHABLE();
  }
}

#if defined(__x86_64__)
IRS_TARGET_AVX512 void EncodeScalar512(const ScalarCodec& sq, const float* x,
                                       uint8_t* codes, size_t n) noexcept {
  EncodeOf(sq, x, codes, n);
}
#endif

}  // namespace

ScalarCodec::ScalarCodec(uint32_t d, VectorQuantization quant)
  : d{d}, quant{quant}, code_size{[&] -> uint32_t {
      if (IsNibble(quant)) {
        return (d + 1) / 2;
      }
      if (IsHalf(quant)) {
        return d * 2;
      }
      return d;
    }()} {
  SDB_ASSERT(d > 0);
}

void EncodeScalar(const ScalarCodec& sq, const float* x, uint8_t* codes,
                  size_t n) {
#if defined(__x86_64__)
  if (HasAvx512()) {
    EncodeScalar512(sq, x, codes, n);
    return;
  }
#endif
  EncodeOf(sq, x, codes, n);
}

void DecodeScalar(const ScalarCodec& sq, const uint8_t* code, float* x) {
  const size_t d = sq.d;
  if (IsHalf(sq.quant)) {
    for (size_t i = 0; i < d; i++) {
      x[i] = DecodeHalf(sq.quant, Load16(code, i));
    }
    return;
  }
  const bool uniform = IsUniform(sq.quant);
  for (size_t i = 0; i < d; i++) {
    const float xi = NormalizedComponent(sq.quant, code, i);
    const float vmin = sq.trained[uniform ? 0 : i];
    const float vdiff = sq.trained[uniform ? 1 : d + i];
    x[i] = vmin + xi * vdiff;
  }
}

void TrainScalar(const ScalarCodec& sq, const float* query, bool l2,
                 bool integer, ScalarWeights& w) {
  const size_t d = sq.d;
  const size_t padded = (d + kWeightPad - 1) / kWeightPad * kWeightPad;
  const bool uniform = IsUniform(sq.quant);
  const bool squares = l2 && !uniform && !IsHalf(sq.quant);
  w.quant = sq.quant;
  w.l2 = l2;
  w.d = d;
  w.a.resize(d);
  w.a.resize(padded);
  w.b.resize(squares ? d : 0);
  w.b.resize(squares ? padded : 0);
  w.bias = 0;
  w.uniform_sq = 0;
  w.uq.clear();
  if (IsHalf(sq.quant)) {
    std::copy_n(query, d, w.a.data());
    return;
  }
  const float levels = IsByte(sq.quant) ? 255.f : 15.f;
  const float* vmin = sq.trained.data();
  const float* vdiff = sq.trained.data() + (uniform ? 1 : d);
  const size_t stride = uniform ? 0 : 1;
  double bias = 0;
  for (size_t i = 0; i < d; i++) {
    const size_t j = i * stride;
    const float s = vdiff[j] / levels;
    if (l2) {
      const float a = query[i] - vmin[j] - 0.5f * s;
      bias += double(a) * a;
      w.a[i] = -2.f * a * s;
      if (uniform) {
        w.uniform_sq = s * s;
      } else {
        w.b[i] = s * s;
      }
    } else {
      bias += double(query[i]) * (vmin[j] + 0.5f * s);
      w.a[i] = query[i] * s;
    }
  }
  w.bias = static_cast<float>(bias);
  if (!integer || l2 || !IsByte(sq.quant)) {
    return;
  }
  const float* src = uniform ? query : w.a.data();
  const float s0 = uniform ? vdiff[0] / 255.f : 1.f;
  float qmin = src[0];
  float qmax = src[0];
  for (size_t i = 1; i < d; i++) {
    qmin = std::min(qmin, src[i]);
    qmax = std::max(qmax, src[i]);
  }
  const float qdiff = qmax - qmin;
  if (!(qdiff > 0)) {
    return;
  }
  const float mid = 0.5f * (qmin + qmax);
  const float t = qdiff / 254.f;
  const float inv = 1.f / t;
  w.uq.resize(d);
  for (size_t i = 0; i < d; i++) {
    const float u = std::nearbyint((src[i] - mid) * inv);
    w.uq[i] = static_cast<int8_t>(std::clamp(u, -127.f, 127.f));
  }
  w.int_dot_scale = s0 * t;
  w.int_sum_scale = s0 * mid;
}

void ScoreScalar(std::span<const ScalarWeights* const> queries,
                 const ScalarRows& rows, size_t n, float* out,
                 size_t stride) noexcept {
  SDB_ASSERT(!queries.empty());
  Resolve<BoolAxis>(rows.ids != nullptr, [&]<bool G> {
    const RowsOf<G> row{rows, n};
#if defined(__x86_64__)
    const auto integer = [](const auto* w) { return IntIp(*w); };
    if (HasAvx512Vnni() && absl::c_any_of(queries, integer)) {
      for (size_t q = 0; q < queries.size(); ++q) {
        if (integer(queries[q])) {
          ScoreRowsVnni(*queries[q], row, out + q * stride);
        } else {
          ScoreFloats(queries.subspan(q, 1), row, out + q * stride, stride);
        }
      }
      return;
    }
#endif
    ScoreFloats(queries, row, out, stride);
  });
}

}  // namespace irs::quantizers

#pragma clang diagnostic pop
