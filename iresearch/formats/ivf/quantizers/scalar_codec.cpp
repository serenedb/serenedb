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

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstring>

#if defined(__x86_64__)
#include <immintrin.h>
#endif

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/cpu_features.hpp"
#include "iresearch/utils/simd.hpp"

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

template<ScalarLevel L>
inline constexpr size_t kWidth =
  L == ScalarLevel::Lanes16 ? 16 : (L == ScalarLevel::Lanes8 ? 8 : 1);

template<ScalarLevel L>
using Lanes = simd::Vec<float, kWidth<L>>;

#if defined(__x86_64__)
inline constexpr bool kNeon = false;
#else
inline constexpr bool kNeon = true;
#endif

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

template<ScalarLevel L, VectorQuantization K>
IRS_FORCE_INLINE Lanes<L> DecodeRaw(const uint8_t* code, size_t i) noexcept {
  constexpr size_t kW = kWidth<L>;
  using F = Lanes<L>;
  if constexpr (IsNibble(K)) {
    const F f = __builtin_convertvector(UnpackNibbles<kW>(code + i / 2), F);
    if constexpr (L == ScalarLevel::Lanes16) {
      return __builtin_elementwise_fma(f, F{} + 1.f / 15.f, F{} + 0.5f / 15.f);
    } else if constexpr (kNeon) {
      return (f + 0.5f) / 15.0f;
    } else {
      return (f + 0.5f) * (1.f / 15.f);
    }
  } else if constexpr (K == FP16) {
    return __builtin_convertvector(
      std::bit_cast<simd::Vec<_Float16, kW>>(
        simd::Load<simd::Vec<uint16_t, kW>>(code + 2 * i)),
      F);
  } else {
    const auto bits =
      __builtin_convertvector(simd::Load<simd::Vec<uint16_t, kW>>(code + 2 * i),
                              simd::Vec<uint32_t, kW>);
    return std::bit_cast<F>(bits << 16);
  }
}

struct ScalarState {
  const float* vmin;
  const float* vdiff;
  const float* query;
  const float* adjusted;
  float scale;
  float bias;
  size_t d;
};

template<ScalarLevel L, VectorQuantization K>
IRS_FORCE_INLINE Lanes<L> Reconstruct(const ScalarState& s, const uint8_t* code,
                                      size_t i) noexcept {
  using F = Lanes<L>;
  const F raw = DecodeRaw<L, K>(code, i);
  if constexpr (IsHalf(K)) {
    return raw;
  } else if constexpr (IsUniform(K)) {
    return __builtin_elementwise_fma(raw, F{} + s.vdiff[0], F{} + s.vmin[0]);
  } else {
    return __builtin_elementwise_fma(raw, simd::Load<F>(s.vdiff + i),
                                     simd::Load<F>(s.vmin + i));
  }
}

template<ScalarLevel L, bool L2>
IRS_FORCE_INLINE void Accumulate(Lanes<L>& acc, Lanes<L> y,
                                 Lanes<L> x) noexcept {
  constexpr bool kFused = L == ScalarLevel::Lanes8 && !kNeon;
  if constexpr (L2) {
    const auto t = y - x;
    if constexpr (kFused) {
      acc = __builtin_elementwise_fma(t, t, acc);
    } else {
      const auto sq = t * t;
      acc = acc + sq;
    }
  } else {
    if constexpr (kFused) {
      acc = __builtin_elementwise_fma(y, x, acc);
    } else {
      const auto p = y * x;
      acc = acc + p;
    }
  }
}

template<ScalarLevel L>
IRS_FORCE_INLINE float Reduce(Lanes<L> acc) noexcept {
  if constexpr (L == ScalarLevel::Lanes8 && kNeon) {
    return simd::ReduceAddPairs(acc);
  } else {
    return simd::ReduceAdd(acc);
  }
}

template<ScalarLevel L, VectorQuantization K, bool L2>
IRS_FORCE_INLINE float ScoreOne(const ScalarState& s,
                                const uint8_t* code) noexcept {
  constexpr size_t kW = kWidth<L>;
  using F = Lanes<L>;
  F acc{};
  if constexpr (IsUniform(K)) {
    for (size_t i = 0; i < s.d; i += kW) {
      Accumulate<L, L2>(acc, simd::Load<F>(s.adjusted + i),
                        DecodeRaw<L, K>(code, i));
    }
    return s.bias + s.scale * Reduce<L>(acc);
  } else {
    for (size_t i = 0; i < s.d; i += kW) {
      Accumulate<L, L2>(acc, simd::Load<F>(s.query + i),
                        Reconstruct<L, K>(s, code, i));
    }
    return Reduce<L>(acc);
  }
}

template<bool kGathered>
struct RowsOf {
  const uint8_t* base;
  size_t stride;
  const uint32_t* ids;

  IRS_FORCE_INLINE const uint8_t* operator()(size_t i) const noexcept {
    if constexpr (kGathered) {
      return base + size_t{ids[i]} * stride;
    } else {
      return base + i * stride;
    }
  }
};

template<ScalarLevel L, VectorQuantization K, bool L2, typename Rows>
IRS_FORCE_INLINE void ScoreFour(const ScalarState& s, Rows rows, size_t row,
                                float* out) noexcept {
  constexpr size_t kW = kWidth<L>;
  using F = Lanes<L>;
  const uint8_t* codes[4] = {rows(row), rows(row + 1), rows(row + 2),
                             rows(row + 3)};
  F acc[4] = {};
  for (size_t i = 0; i < s.d; i += kW) {
    F x[4];
    for (size_t k = 0; k < 4; ++k) {
      x[k] = Reconstruct<L, K>(s, codes[k], i);
    }
    const F y = simd::Load<F>(s.query + i);
    for (size_t k = 0; k < 4; ++k) {
      Accumulate<L, L2>(acc[k], y, x[k]);
    }
  }
  for (size_t k = 0; k < 4; ++k) {
    out[k] = Reduce<L>(acc[k]);
  }
}

template<VectorQuantization K, bool L2>
IRS_FORCE_INLINE float ScoreOneScalar(const ScalarState& s,
                                      const uint8_t* code) noexcept {
  float accu = 0;
  for (size_t i = 0; i < s.d; i++) {
    float xi;
    if constexpr (IsHalf(K)) {
      xi = DecodeHalf(K, Load16(code, i));
    } else {
      const float c = NormalizedComponent(K, code, i);
      const size_t j = IsUniform(K) ? 0 : i;
      xi = s.vmin[j] + c * s.vdiff[j];
    }
    if constexpr (L2) {
      const float tmp = s.query[i] - xi;
      accu += tmp * tmp;
    } else {
      accu += s.query[i] * xi;
    }
  }
  return accu;
}

template<ScalarLevel L, VectorQuantization K, bool L2, typename Rows>
IRS_FORCE_INLINE void ScoreRows(const ScalarState& s, Rows rows, size_t n,
                                float* out) noexcept {
  size_t i = 0;
  if constexpr (L == ScalarLevel::Scalar) {
    for (; i < n; ++i) {
      out[i] = ScoreOneScalar<K, L2>(s, rows(i));
    }
  } else {
    for (; i + 4 <= n; i += 4) {
      ScoreFour<L, K, L2>(s, rows, i, out + i);
    }
    for (; i < n; ++i) {
      out[i] = ScoreOne<L, K, L2>(s, rows(i));
    }
  }
}

template<ScalarLevel L, VectorQuantization K, bool L2>
IRS_FORCE_INLINE void ScoreRowsFrom(const ScalarState& s,
                                    const ScalarRows& rows, size_t n,
                                    float* out) noexcept {
  if (rows.ids != nullptr) {
    ScoreRows<L, K, L2>(s, RowsOf<true>{rows.base, rows.stride, rows.ids}, n,
                        out);
  } else {
    ScoreRows<L, K, L2>(s, RowsOf<false>{rows.base, rows.stride, nullptr}, n,
                        out);
  }
}

template<ScalarLevel L, bool L2>
IRS_FORCE_INLINE void ScoreRowsOf(VectorQuantization quant,
                                  const ScalarState& s, const ScalarRows& rows,
                                  size_t n, float* out) noexcept {
  switch (quant) {
    case SQ4:
      return ScoreRowsFrom<L, SQ4, L2>(s, rows, n, out);
    case USQ4:
      return ScoreRowsFrom<L, USQ4, L2>(s, rows, n, out);
    case FP16:
      return ScoreRowsFrom<L, FP16, L2>(s, rows, n, out);
    case BF16:
      return ScoreRowsFrom<L, BF16, L2>(s, rows, n, out);
    default:
      SDB_UNREACHABLE();
  }
}

#if defined(__x86_64__)
IRS_TARGET_AVX512 void ScoreRows512(bool l2, VectorQuantization quant,
                                    const ScalarState& s,
                                    const ScalarRows& rows, size_t n,
                                    float* out) noexcept {
  if (l2) {
    ScoreRowsOf<ScalarLevel::Lanes16, true>(quant, s, rows, n, out);
  } else {
    ScoreRowsOf<ScalarLevel::Lanes16, false>(quant, s, rows, n, out);
  }
}
#endif

template<size_t W, bool kMaskedTail>
IRS_FORCE_INLINE void Sq8Four(const Sq8Weights& w, const uint8_t* const* codes,
                              float* out) noexcept {
  using F = simd::Vec<float, W>;
  using I = simd::Vec<int32_t, W>;
  using B = simd::Vec<uint8_t, W>;
  F acc[4] = {};
  F acc2[4] = {};
  I isq[4] = {};
  const float* a = w.a.data();
  const float* b = w.b.data();
  const size_t d = w.d;
  const bool l2 = w.l2;
  const bool uniform_l2 = w.UniformL2();
  const auto step = [&](F va, F vb, const B* bytes) IRS_FORCE_INLINE {
    for (size_t k = 0; k < 4; k++) {
      const I ci = __builtin_convertvector(bytes[k], I);
      const F c = __builtin_convertvector(ci, F);
      acc[k] = __builtin_elementwise_fma(va, c, acc[k]);
      if (uniform_l2) {
        isq[k] += ci * ci;
      } else if (l2) {
        acc2[k] = __builtin_elementwise_fma(vb, c * c, acc2[k]);
      }
    }
  };
  size_t i = 0;
  for (; i + W <= d; i += W) {
    const F va = simd::Load<F>(a + i);
    const F vb = (l2 && !uniform_l2) ? simd::Load<F>(b + i) : F{};
    B bytes[4];
    for (size_t k = 0; k < 4; ++k) {
      bytes[k] = simd::Load<B>(codes[k] + i);
    }
    step(va, vb, bytes);
  }
  float tail[4] = {0, 0, 0, 0};
  if constexpr (kMaskedTail) {
    if (i < d) {
      const size_t live = d - i;
      F va{};
      F vb{};
      B bytes[4] = {};
      for (size_t j = 0; j < live; ++j) {
        va[j] = a[i + j];
        if (l2 && !uniform_l2) {
          vb[j] = b[i + j];
        }
        for (size_t k = 0; k < 4; ++k) {
          bytes[k][j] = codes[k][i + j];
        }
      }
      step(va, vb, bytes);
    }
  } else {
    for (; i < d; i++) {
      for (size_t k = 0; k < 4; k++) {
        const auto c = static_cast<float>(codes[k][i]);
        if (uniform_l2) {
          tail[k] += a[i] * c + w.uniform_sq * c * c;
        } else {
          tail[k] += l2 ? a[i] * c + b[i] * c * c : a[i] * c;
        }
      }
    }
  }
  for (size_t k = 0; k < 4; k++) {
    F s = acc[k];
    if (uniform_l2) {
      s = __builtin_elementwise_fma(F{} + w.uniform_sq,
                                    __builtin_convertvector(isq[k], F), s);
    } else if (l2) {
      s = s + acc2[k];
    }
    float r;
    if constexpr (kMaskedTail) {
      r = w.bias + simd::ReduceAdd(s);
    } else if constexpr (kNeon) {
      r = w.bias + simd::ReduceAddPairs(s) + tail[k];
    } else {
      r = w.bias + simd::ReduceAdd(s) + tail[k];
    }
    out[k] = l2 ? -r : r;
  }
}

#if defined(__x86_64__)
IRS_TARGET_AVX512_VNNI void Sq8FourVnni(const Sq8Weights& w,
                                        const uint8_t* const* codes,
                                        float* out) noexcept {
  const int8_t* uq = w.uq.data();
  const size_t d = w.d;
  const __m512i zero = _mm512_setzero_si512();
  for (int k = 0; k < 4; k++) {
    __m512i dot = _mm512_setzero_si512();
    __m512i sc = _mm512_setzero_si512();
    size_t i = 0;
    for (; i + 64 <= d; i += 64) {
      const __m512i cv = _mm512_loadu_si512(codes[k] + i);
      const __m512i qv = _mm512_loadu_si512(uq + i);
      dot = _mm512_dpbusd_epi32(dot, cv, qv);
      sc = _mm512_add_epi64(sc, _mm512_sad_epu8(cv, zero));
    }
    int64_t idot = _mm512_reduce_add_epi32(dot);
    int64_t isum = _mm512_reduce_add_epi64(sc);
    for (; i < d; i++) {
      idot += int64_t{codes[k][i]} * int64_t{uq[i]};
      isum += int64_t{codes[k][i]};
    }
    out[k] = static_cast<float>(idot) * w.int_dot_scale +
             static_cast<float>(isum) * w.int_sum_scale + w.int_bias;
  }
}

IRS_TARGET_AVX512 void Sq8Four512(const Sq8Weights& w,
                                  const uint8_t* const* codes,
                                  float* out) noexcept {
  Sq8Four<16, true>(w, codes, out);
}
#endif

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

ScalarDistance::ScalarDistance(const ScalarCodec& sq, bool l2)
  : _sq{sq},
    _level{[&] {
#if defined(__x86_64__)
      if (HasAvx512() && sq.d % 16 == 0) {
        return ScalarLevel::Lanes16;
      }
#endif
      return sq.d % 8 == 0 ? ScalarLevel::Lanes8 : ScalarLevel::Scalar;
    }()},
    _l2{l2} {
  SDB_ASSERT(!IsByte(sq.quant));
}

void ScalarDistance::SetQuery(const float* query) {
  _query = query;
  if (_level == ScalarLevel::Scalar || !IsUniform(_sq.quant)) {
    return;
  }
  const size_t d = _sq.d;
  const float vmin = _sq.trained[0];
  const float vdiff = _sq.trained[1];
  _query_adjusted.resize(d);
  if (_l2) {
    _bias = 0;
    if (vdiff == 0) {
      for (size_t i = 0; i < d; i++) {
        _query_adjusted[i] = 0;
        _bias += (query[i] - vmin) * (query[i] - vmin);
      }
      _scale = 0;
      return;
    }
    const float inv_vdiff = 1.0f / vdiff;
    for (size_t i = 0; i < d; i++) {
      _query_adjusted[i] = (query[i] - vmin) * inv_vdiff;
    }
    _scale = vdiff * vdiff;
    return;
  }
  float sum_q = 0;
  for (size_t i = 0; i < d; i++) {
    _query_adjusted[i] = query[i];
    sum_q += query[i];
  }
  _scale = vdiff;
  _bias = vmin * sum_q;
}

void ScalarDistance::Score(const ScalarRows& rows, size_t n, float* out) const {
  const bool uniform = IsUniform(_sq.quant);
  const ScalarState s{
    .vmin = _sq.trained.empty() ? nullptr : _sq.trained.data(),
    .vdiff = _sq.trained.empty() ? nullptr
                                 : _sq.trained.data() + (uniform ? 1 : _sq.d),
    .query = _query,
    .adjusted = _query_adjusted.data(),
    .scale = _scale,
    .bias = _bias,
    .d = _sq.d,
  };
  switch (_level) {
    case ScalarLevel::Lanes16:
#if defined(__x86_64__)
      ScoreRows512(_l2, _sq.quant, s, rows, n, out);
#endif
      return;
    case ScalarLevel::Lanes8:
      if (_l2) {
        ScoreRowsOf<ScalarLevel::Lanes8, true>(_sq.quant, s, rows, n, out);
      } else {
        ScoreRowsOf<ScalarLevel::Lanes8, false>(_sq.quant, s, rows, n, out);
      }
      return;
    case ScalarLevel::Scalar:
      if (_l2) {
        ScoreRowsOf<ScalarLevel::Scalar, true>(_sq.quant, s, rows, n, out);
      } else {
        ScoreRowsOf<ScalarLevel::Scalar, false>(_sq.quant, s, rows, n, out);
      }
      return;
  }
}

void TrainSq8(const ScalarCodec& sq, const float* query, bool l2, bool integer,
              Sq8Weights& w) {
  const bool uniform = sq.quant == USQ8;
  SDB_ASSERT(uniform || sq.quant == SQ8);
  const float* vmin = sq.trained.data();
  const float* vdiff = sq.trained.data() + (uniform ? 1 : sq.d);
  const size_t stride = uniform ? 0 : 1;
  w.d = sq.d;
  w.l2 = l2;
  w.a.resize(sq.d);
  w.b.resize(l2 && !uniform ? sq.d : 0);
  w.uniform_sq = 0;
  double bias = 0;
  for (size_t i = 0; i < sq.d; i++) {
    const size_t j = i * stride;
    const float s = vdiff[j] / 255.f;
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
  w.uq.clear();
  if (integer && !l2) {
    const float* src = uniform ? query : w.a.data();
    const float s0 = uniform ? vdiff[0] / 255.f : 1.f;
    float qmin = src[0];
    float qmax = src[0];
    for (size_t i = 1; i < sq.d; i++) {
      qmin = std::min(qmin, src[i]);
      qmax = std::max(qmax, src[i]);
    }
    const float qdiff = qmax - qmin;
    if (qdiff > 0) {
      const float mid = 0.5f * (qmin + qmax);
      const float t = qdiff / 254.f;
      const float inv = 1.f / t;
      w.uq.resize(sq.d);
      for (size_t i = 0; i < sq.d; i++) {
        const float u = std::nearbyint((src[i] - mid) * inv);
        w.uq[i] = static_cast<int8_t>(std::clamp(u, -127.f, 127.f));
      }
      w.int_dot_scale = s0 * t;
      w.int_sum_scale = s0 * mid;
      w.int_bias = w.bias;
    }
  }
}

namespace {

void Sq8FourBase(const Sq8Weights& w, const uint8_t* const* codes,
                 float* out) noexcept {
#if defined(__x86_64__)
  Sq8Four<8, false>(w, codes, out);
#else
  Sq8Four<4, false>(w, codes, out);
#endif
}

}  // namespace

Sq8FourFn Sq8FourKernel(const Sq8Weights& w) noexcept {
#if defined(__x86_64__)
  if (HasAvx512()) {
    return w.IntIp() && HasAvx512Vnni() ? &Sq8FourVnni : &Sq8Four512;
  }
#endif
  return &Sq8FourBase;
}

}  // namespace irs::quantizers

#pragma clang diagnostic pop
