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

#include <absl/algorithm/container.h>
#include <faiss/MetricType.h>
#include <faiss/impl/ScalarQuantizer.h>
#include <faiss/impl/scalar_quantizer/sq8_batch.h>

#include <limits>
#include <optional>
#include <utility>

#if defined(__aarch64__)
#include <arm_neon.h>
#endif

#include "iresearch/formats/ivf/quantizers/common.hpp"

namespace irs::quantizers {
namespace {

faiss::ScalarQuantizer::QuantizerType FaissScalarType(
  VectorQuantization quant) {
  switch (quant) {
    case VectorQuantization::SQ4:
      return faiss::ScalarQuantizer::QuantizerType::QT_4bit;
    case VectorQuantization::USQ8:
      return faiss::ScalarQuantizer::QuantizerType::QT_8bit_uniform;
    case VectorQuantization::USQ4:
      return faiss::ScalarQuantizer::QuantizerType::QT_4bit_uniform;
    case VectorQuantization::FP16:
      return faiss::ScalarQuantizer::QuantizerType::QT_fp16;
    case VectorQuantization::BF16:
      return faiss::ScalarQuantizer::QuantizerType::QT_bf16;
    default:
      return faiss::ScalarQuantizer::QuantizerType::QT_8bit;
  }
}

constexpr size_t kEncodeTile = kFastScanBbs;

struct Sq8Levels {
  const float* a;
  uint32_t d;
  uint32_t width;
  uint32_t query_step;
  float bias;
  const float* level_bias;
  const float* query;
};

struct Sq8LevelRows {
  const uint8_t* const* codes;
  const float* const* tails;
  uint32_t tail_stride;
  size_t n;
};

constexpr size_t kSq8LevelRows = 64;
constexpr size_t kSq8LevelRowsAhead = 8;

void Sq8FetchLines(const void* from, size_t bytes) noexcept {
  const auto first = reinterpret_cast<uintptr_t>(from) & ~uintptr_t{63};
  const auto last = reinterpret_cast<uintptr_t>(from) + bytes - 1;
  for (auto line = first; line <= last; line += 64) {
    __builtin_prefetch(reinterpret_cast<const void*>(line), 0, 3);
  }
}

void Sq8FetchLevel(const Sq8Levels& lv, const uint8_t* code,
                   uint32_t k) noexcept {
  const uint32_t b = k * lv.width;
  if (b < lv.d) {
    Sq8FetchLines(code + b, std::min(lv.d, b + lv.width) - b);
  }
}

void Sq8FetchRow(const Sq8Levels& lv, const Sq8LevelRows& rows,
                 size_t i) noexcept {
  Sq8FetchLevel(lv, rows.codes[i], 0);
  Sq8FetchLevel(lv, rows.codes[i], 1);
  Sq8FetchLines(rows.tails[i], rows.tail_stride * sizeof(float));
}

template<typename F>
IRS_FORCE_INLINE void Sq8ScoreLevelsOf(const Sq8Levels& lv,
                                       const Sq8LevelRows& rows,
                                       score_t threshold,
                                       score_t* out) noexcept {
  constexpr uint32_t kN = simd::kLanes<F>;
  const auto fma = [&](F& acc, const uint8_t* code, uint32_t o)
                     IRS_FORCE_INLINE {
                       simd::Vec<uint8_t, kN> bytes;
                       F weights;
                       std::memcpy(&bytes, code + o, sizeof bytes);
                       std::memcpy(&weights, lv.a + o, sizeof weights);
                       acc += __builtin_convertvector(bytes, F) * weights;
                     };
  F acc0[kSq8LevelRows];
  F acc1[kSq8LevelRows];
  uint8_t live[kSq8LevelRows];
  for (size_t i = 0; i < rows.n; ++i) {
    acc0[i] = F{};
    acc1[i] = F{};
    live[i] = static_cast<uint8_t>(i);
  }
  for (size_t i = 0; i < std::min(rows.n, kSq8LevelRowsAhead); ++i) {
    Sq8FetchRow(lv, rows, i);
  }
  size_t alive = rows.n;
  for (uint32_t k = 0, b = 0; alive != 0; ++k) {
    const uint32_t end = std::min(lv.d, b + lv.width);
    size_t kept = 0;
    for (size_t j = 0; j < alive; ++j) {
      if (k == 0 && j + kSq8LevelRowsAhead < alive) {
        Sq8FetchRow(lv, rows, j + kSq8LevelRowsAhead);
      }
      const auto i = live[j];
      const uint8_t* code = rows.codes[i];
      F a0 = acc0[i];
      F a1 = acc1[i];
      uint32_t o = b;
      for (; o + 2 * kN <= end; o += 2 * kN) {
        fma(a0, code, o);
        fma(a1, code, o + kN);
      }
      if (o + kN <= end) {
        fma(a0, code, o);
        o += kN;
      }
      float dot = simd::ReduceAdd(a0 + a1);
      for (; o < end; ++o) {
        dot += lv.a[o] * static_cast<float>(code[o]);
      }
      if (end == lv.d) {
        out[i] = lv.bias + dot;
        continue;
      }
      if (dot + lv.level_bias[k + 1] +
            lv.query[end / lv.query_step] * rows.tails[i][k] <
          threshold) {
        out[i] = std::numeric_limits<score_t>::lowest();
        continue;
      }
      Sq8FetchLevel(lv, code, k + 2);
      acc0[i] = a0;
      acc1[i] = a1;
      live[kept++] = i;
    }
    alive = kept;
    b = end;
  }
}

#if defined(__x86_64__)
IRS_TARGET_AVX512 void Sq8ScoreLevels512(const Sq8Levels& lv,
                                         const Sq8LevelRows& rows,
                                         score_t threshold,
                                         score_t* out) noexcept {
  Sq8ScoreLevelsOf<simd::F32x16>(lv, rows, threshold, out);
}
#endif

using Sq8Weights = faiss::scalar_quantizer::SQ8BatchWeights;

constexpr size_t kSq8Codes = 4;
constexpr size_t kSq8Queries = 4;
constexpr size_t kSq8Ahead = 8;
constexpr size_t kSq8PrefetchBytes = 128;

#if defined(__aarch64__)
template<size_t NQ>
void Sq8Tile(const Sq8Weights* const* w, const uint8_t* const* codes,
             score_t* out, size_t d) noexcept {
  float32x4_t acc[NQ][kSq8Codes];
  float32x4_t sq[kSq8Codes];
  uint32x4_t isq[kSq8Codes];
  for (size_t k = 0; k < kSq8Codes; ++k) {
    for (size_t q = 0; q < NQ; ++q) {
      acc[q][k] = vdupq_n_f32(0.f);
    }
    sq[k] = vdupq_n_f32(0.f);
    isq[k] = vdupq_n_u32(0);
  }
  const bool l2 = w[0]->l2;
  const bool uniform = w[0]->uniform_l2();
  const bool squares = l2 && !uniform;
  const float* b = w[0]->b.data();
  size_t i = 0;
  for (; i + 4 <= d; i += 4) {
    float32x4_t va[NQ];
    for (size_t q = 0; q < NQ; ++q) {
      va[q] = vld1q_f32(w[q]->a.data() + i);
    }
    const float32x4_t vb = squares ? vld1q_f32(b + i) : vdupq_n_f32(0.f);
    for (size_t k = 0; k < kSq8Codes; ++k) {
      uint32_t packed = 0;
      std::memcpy(&packed, codes[k] + i, sizeof(packed));
      const uint16x4_t half =
        vget_low_u16(vmovl_u8(vreinterpret_u8_u32(vdup_n_u32(packed))));
      const float32x4_t c = vcvtq_f32_u32(vmovl_u16(half));
      if (uniform) {
        isq[k] = vaddq_u32(isq[k], vmull_u16(half, half));
      }
      if (squares) {
        sq[k] = vfmaq_f32(sq[k], vb, vmulq_f32(c, c));
      }
      for (size_t q = 0; q < NQ; ++q) {
        acc[q][k] = vfmaq_f32(acc[q][k], va[q], c);
      }
    }
  }
  float tail[NQ][kSq8Codes] = {};
  for (; i < d; ++i) {
    for (size_t k = 0; k < kSq8Codes; ++k) {
      const float c = codes[k][i];
      for (size_t q = 0; q < NQ; ++q) {
        const float a = w[q]->a[i];
        if (uniform) {
          tail[q][k] += a * c + w[q]->uniform_sq * c * c;
        } else {
          tail[q][k] += l2 ? a * c + b[i] * c * c : a * c;
        }
      }
    }
  }
  for (size_t q = 0; q < NQ; ++q) {
    for (size_t k = 0; k < kSq8Codes; ++k) {
      float32x4_t s = acc[q][k];
      if (uniform) {
        s = vfmaq_n_f32(s, vcvtq_f32_u32(isq[k]), w[q]->uniform_sq);
      } else if (l2) {
        s = vaddq_f32(s, sq[k]);
      }
      const float r = w[q]->bias + vaddvq_f32(s) + tail[q][k];
      out[q * kSq8Codes + k] = l2 ? -r : r;
    }
  }
}
#elif defined(__x86_64__) && defined(__AVX2__)
float Sq8Sum(__m256 s) noexcept {
  __m128 h = _mm_add_ps(_mm256_castps256_ps128(s), _mm256_extractf128_ps(s, 1));
  h = _mm_add_ps(h, _mm_movehl_ps(h, h));
  h = _mm_add_ss(h, _mm_movehdup_ps(h));
  return _mm_cvtss_f32(h);
}

template<size_t NQ, size_t NC>
void Sq8Tile256(const Sq8Weights* const* w, const uint8_t* const* codes,
                score_t* out, size_t d) noexcept {
  __m256 acc[NQ][NC];
  __m256 sq[NC];
  __m256i isq[NC];
  for (size_t k = 0; k < NC; ++k) {
    for (size_t q = 0; q < NQ; ++q) {
      acc[q][k] = _mm256_setzero_ps();
    }
    sq[k] = _mm256_setzero_ps();
    isq[k] = _mm256_setzero_si256();
  }
  const bool l2 = w[0]->l2;
  const bool uniform = w[0]->uniform_l2();
  const bool squares = l2 && !uniform;
  const float* b = w[0]->b.data();
  size_t i = 0;
  for (; i + 8 <= d; i += 8) {
    __m256 va[NQ];
    for (size_t q = 0; q < NQ; ++q) {
      va[q] = _mm256_loadu_ps(w[q]->a.data() + i);
    }
    const __m256 vb = squares ? _mm256_loadu_ps(b + i) : _mm256_setzero_ps();
    for (size_t k = 0; k < NC; ++k) {
      const __m256i ci = _mm256_cvtepu8_epi32(
        _mm_loadl_epi64(reinterpret_cast<const __m128i*>(codes[k] + i)));
      const __m256 c = _mm256_cvtepi32_ps(ci);
      if (uniform) {
        isq[k] = _mm256_add_epi32(isq[k], _mm256_mullo_epi32(ci, ci));
      }
      if (squares) {
        sq[k] = _mm256_fmadd_ps(vb, _mm256_mul_ps(c, c), sq[k]);
      }
      for (size_t q = 0; q < NQ; ++q) {
        acc[q][k] = _mm256_fmadd_ps(va[q], c, acc[q][k]);
      }
    }
  }
  float tail[NQ][NC] = {};
  for (; i < d; ++i) {
    for (size_t k = 0; k < NC; ++k) {
      const float c = codes[k][i];
      for (size_t q = 0; q < NQ; ++q) {
        const float a = w[q]->a[i];
        if (uniform) {
          tail[q][k] += a * c + w[q]->uniform_sq * c * c;
        } else {
          tail[q][k] += l2 ? a * c + b[i] * c * c : a * c;
        }
      }
    }
  }
  for (size_t q = 0; q < NQ; ++q) {
    for (size_t k = 0; k < NC; ++k) {
      __m256 s = acc[q][k];
      if (uniform) {
        s = _mm256_fmadd_ps(_mm256_set1_ps(w[q]->uniform_sq),
                            _mm256_cvtepi32_ps(isq[k]), s);
      } else if (l2) {
        s = _mm256_add_ps(s, sq[k]);
      }
      const float r = w[q]->bias + Sq8Sum(s) + tail[q][k];
      out[q * kSq8Codes + k] = l2 ? -r : r;
    }
  }
}

template<size_t NQ>
IRS_TARGET_AVX512 void Sq8Tile512(const Sq8Weights* const* w,
                                  const uint8_t* const* codes, score_t* out,
                                  size_t d) noexcept {
  __m512 acc[NQ][kSq8Codes];
  __m512 sq[kSq8Codes];
  __m512i isq[kSq8Codes];
  for (size_t k = 0; k < kSq8Codes; ++k) {
    for (size_t q = 0; q < NQ; ++q) {
      acc[q][k] = _mm512_setzero_ps();
    }
    sq[k] = _mm512_setzero_ps();
    isq[k] = _mm512_setzero_si512();
  }
  const bool l2 = w[0]->l2;
  const bool uniform = w[0]->uniform_l2();
  const bool squares = l2 && !uniform;
  const float* b = w[0]->b.data();
  for (size_t i = 0; i < d; i += 16) {
    const auto m = d - i >= 16 ? __mmask16{0xFFFF}
                               : static_cast<__mmask16>((1U << (d - i)) - 1U);
    __m512 va[NQ];
    for (size_t q = 0; q < NQ; ++q) {
      va[q] = _mm512_maskz_loadu_ps(m, w[q]->a.data() + i);
    }
    const __m512 vb =
      squares ? _mm512_maskz_loadu_ps(m, b + i) : _mm512_setzero_ps();
    for (size_t k = 0; k < kSq8Codes; ++k) {
      const __m512i ci =
        _mm512_cvtepu8_epi32(_mm_maskz_loadu_epi8(m, codes[k] + i));
      const __m512 c = _mm512_cvtepi32_ps(ci);
      if (uniform) {
        isq[k] = _mm512_add_epi32(isq[k], _mm512_mullo_epi32(ci, ci));
      }
      if (squares) {
        sq[k] = _mm512_fmadd_ps(vb, _mm512_mul_ps(c, c), sq[k]);
      }
      for (size_t q = 0; q < NQ; ++q) {
        acc[q][k] = _mm512_fmadd_ps(va[q], c, acc[q][k]);
      }
    }
  }
  for (size_t q = 0; q < NQ; ++q) {
    for (size_t k = 0; k < kSq8Codes; ++k) {
      __m512 s = acc[q][k];
      if (uniform) {
        s = _mm512_fmadd_ps(_mm512_set1_ps(w[q]->uniform_sq),
                            _mm512_cvtepi32_ps(isq[k]), s);
      } else if (l2) {
        s = _mm512_add_ps(s, sq[k]);
      }
      const __m256 h =
        _mm256_add_ps(_mm512_castps512_ps256(s), _mm512_extractf32x8_ps(s, 1));
      __m128 r4 =
        _mm_add_ps(_mm256_castps256_ps128(h), _mm256_extractf128_ps(h, 1));
      r4 = _mm_add_ps(r4, _mm_movehl_ps(r4, r4));
      r4 = _mm_add_ss(r4, _mm_movehdup_ps(r4));
      const float r = w[q]->bias + _mm_cvtss_f32(r4);
      out[q * kSq8Codes + k] = l2 ? -r : r;
    }
  }
}
#endif

template<size_t NQ>
void Sq8Tiles(const Sq8Weights* const* w, const uint8_t* const* codes,
              score_t* out, size_t d) noexcept {
#if defined(__aarch64__)
  Sq8Tile<NQ>(w, codes, out, d);
#elif defined(__x86_64__) && defined(__AVX2__)
  if (HasAvx512()) {
    Sq8Tile512<NQ>(w, codes, out, d);
  } else if constexpr (NQ == 1) {
    Sq8Tile256<1, kSq8Codes>(w, codes, out, d);
  } else {
    Sq8Tile256<NQ, 2>(w, codes, out, d);
    Sq8Tile256<NQ, 2>(w, codes + 2, out + 2, d);
  }
#else
  for (size_t q = 0; q < NQ; ++q) {
    faiss::scalar_quantizer::sq8_batch_score4_dispatch(*w[q], codes,
                                                       out + q * kSq8Codes, d);
  }
#endif
}

void Sq8Group(const Sq8Weights* const* w, size_t nq,
              const uint8_t* const* codes, score_t* out, size_t d) noexcept {
  switch (nq) {
    case 1:
      return Sq8Tiles<1>(w, codes, out, d);
    case 2:
      return Sq8Tiles<2>(w, codes, out, d);
    case 3:
      return Sq8Tiles<3>(w, codes, out, d);
    default:
      SDB_ASSERT(nq == kSq8Queries);
      return Sq8Tiles<kSq8Queries>(w, codes, out, d);
  }
}

template<typename Row>
void Sq8Score(std::span<const Sq8Weights* const> w, Row&& row, size_t n,
              score_t* out) {
  SDB_ASSERT(!w.empty());
  const size_t d = w[0]->d;
#if defined(__x86_64__) && defined(__AVX2__)
  if (w[0]->int_ip() && HasAvx512Vnni()) {
    for (size_t q = 0; q < w.size(); ++q) {
      faiss::scalar_quantizer::sq8_batch_score_n(*w[q], row, n, out + q * n, 0);
    }
    return;
  }
#endif
  const size_t head = std::min(d, kSq8PrefetchBytes);
  const auto prefetch = [&](size_t j) {
    if (j < n) {
      const auto* p = reinterpret_cast<const uint8_t*>(row(j));
      for (size_t off = 0; off < head; off += 64) {
        __builtin_prefetch(p + off, 0, 1);
      }
    }
  };
  for (size_t j = 0; j < std::min(n, kSq8Ahead); ++j) {
    prefetch(j);
  }
  score_t tile[kSq8Queries * kSq8Codes];
  for (size_t i = 0; i < n; i += kSq8Codes) {
    for (size_t j = i + kSq8Ahead; j < i + kSq8Ahead + kSq8Codes; ++j) {
      prefetch(j);
    }
    const size_t m = std::min(kSq8Codes, n - i);
    const uint8_t* codes[kSq8Codes];
    for (size_t k = 0; k < kSq8Codes; ++k) {
      codes[k] = reinterpret_cast<const uint8_t*>(row(k < m ? i + k : i));
    }
    for (size_t q = 0; q < w.size(); q += kSq8Queries) {
      const size_t nq = std::min(kSq8Queries, w.size() - q);
      Sq8Group(w.data() + q, nq, codes, tile, d);
      for (size_t g = 0; g < nq; ++g) {
        std::copy_n(tile + g * kSq8Codes, m, out + (q + g) * n + i);
      }
    }
  }
}

void Sq8ScoreLevels(const Sq8Levels& lv, const Sq8LevelRows& rows,
                    score_t threshold, score_t* out) noexcept {
  Sq8ScoreLevelsOf<simd::F32x8>(lv, rows, threshold, out);
}

enum class SqKind : uint8_t {
  Nibbles,
  NibblesL2,
  NibblesL2Uniform,
  Halves,
  HalvesL2,
  BHalves,
  BHalvesL2,
};

enum class SqCodes : uint8_t {
  Nibbles,
  Halves,
  BHalves,
};

constexpr SqCodes CodesOf(SqKind kind) noexcept {
  switch (kind) {
    case SqKind::Nibbles:
    case SqKind::NibblesL2:
    case SqKind::NibblesL2Uniform:
      return SqCodes::Nibbles;
    case SqKind::Halves:
    case SqKind::HalvesL2:
      return SqCodes::Halves;
    case SqKind::BHalves:
    case SqKind::BHalvesL2:
      return SqCodes::BHalves;
  }
  return SqCodes::Nibbles;
}

constexpr bool IsL2(SqKind kind) noexcept {
  return kind == SqKind::NibblesL2 || kind == SqKind::NibblesL2Uniform ||
         kind == SqKind::HalvesL2 || kind == SqKind::BHalvesL2;
}

struct SqWeights {
  std::vector<float> a;
  std::vector<float> b;
  float bias = 0;
  float uniform_sq = 0;
};

struct SqRows {
  const byte_type* base;
  size_t stride;
  const uint32_t* ids;
  size_t n;
};

constexpr size_t kSqQueries = 4;
constexpr size_t kSqTile = 8;
constexpr size_t kSqPad = 16;

using SqRestAxis = ArrayAxis<std::array<size_t, kSqQueries>{0, 1, 2, 3}>;

std::optional<SqKind> SqKindOf(const faiss::ScalarQuantizer& sq, bool l2) {
  using QT = faiss::ScalarQuantizer::QuantizerType;
  const bool nibbles = sq.code_size == (sq.d + 1) / 2;
  const bool halves = sq.code_size == 2 * sq.d;
  switch (sq.qtype) {
    case QT::QT_4bit:
      return nibbles ? std::optional{l2 ? SqKind::NibblesL2 : SqKind::Nibbles}
                     : std::nullopt;
    case QT::QT_4bit_uniform:
      return nibbles
               ? std::optional{l2 ? SqKind::NibblesL2Uniform : SqKind::Nibbles}
               : std::nullopt;
    case QT::QT_fp16:
      return halves ? std::optional{l2 ? SqKind::HalvesL2 : SqKind::Halves}
                    : std::nullopt;
    case QT::QT_bf16:
      return halves ? std::optional{l2 ? SqKind::BHalvesL2 : SqKind::BHalves}
                    : std::nullopt;
    default:
      return std::nullopt;
  }
}

void SqTrain(const faiss::ScalarQuantizer& sq, SqKind kind,
             std::span<const float> query, SqWeights& w) {
  const size_t d = sq.d;
  const size_t padded = (d + kSqPad - 1) / kSqPad * kSqPad;
  w.bias = 0;
  w.uniform_sq = 0;
  w.a.assign(padded, 0.f);
  w.b.clear();
  if (CodesOf(kind) != SqCodes::Nibbles) {
    absl::c_copy(query, w.a.begin());
    return;
  }
  const bool uniform = sq.qtype == faiss::ScalarQuantizer::QT_4bit_uniform;
  const float* vmin = sq.trained.data();
  const float* vdiff = sq.trained.data() + (uniform ? 1 : d);
  const size_t stride = uniform ? 0 : 1;
  if (kind == SqKind::NibblesL2) {
    w.b.assign(padded, 0.f);
  }
  double bias = 0;
  for (size_t i = 0; i < d; ++i) {
    const size_t j = i * stride;
    const float s = vdiff[j] / 15.f;
    if (IsL2(kind)) {
      const float a = query[i] - vmin[j] - 0.5f * s;
      bias += double{a} * a;
      w.a[i] = -2.f * a * s;
      if (uniform) {
        w.uniform_sq = s * s;
      } else {
        w.b[i] = s * s;
      }
    } else {
      bias += double{query[i]} * (vmin[j] + 0.5f * s);
      w.a[i] = query[i] * s;
    }
  }
  w.bias = static_cast<float>(bias);
}

template<size_t... J, typename H, typename V>
IRS_FORCE_INLINE void SqInterleave(const H& lo, const H& hi, V& out,
                                   std::index_sequence<J...>) noexcept {
  constexpr size_t kHalf = sizeof...(J) / 2;
  out = __builtin_shufflevector(lo, hi, (J % 2 ? kHalf + J / 2 : J / 2)...);
}

template<SqCodes C, typename F>
IRS_FORCE_INLINE void SqLoad(const uint8_t* code, size_t i, F& out) noexcept {
  constexpr size_t kN = simd::kLanes<F>;
  if constexpr (C == SqCodes::Nibbles) {
    simd::Vec<uint8_t, kN / 2> bytes;
    std::memcpy(&bytes, code + i / 2, sizeof bytes);
    simd::Vec<uint8_t, kN> nibbles;
    SqInterleave(bytes & 0xF, bytes >> 4, nibbles,
                 std::make_index_sequence<kN>{});
    out = __builtin_convertvector(nibbles, F);
  } else if constexpr (C == SqCodes::Halves) {
    simd::Vec<_Float16, kN> halves;
    std::memcpy(&halves, code + 2 * i, sizeof halves);
    out = __builtin_convertvector(halves, F);
  } else {
    simd::Vec<uint16_t, kN> halves;
    std::memcpy(&halves, code + 2 * i, sizeof halves);
    const auto bits = __builtin_convertvector(halves, simd::Vec<uint32_t, kN>)
                      << 16;
    std::memcpy(&out, &bits, sizeof out);
  }
}

template<SqCodes C, typename F>
IRS_FORCE_INLINE void SqLoadTail(const uint8_t* code, size_t i, size_t d,
                                 F& out) noexcept {
  const size_t rest = d - i;
  uint8_t bytes[2 * simd::kLanes<F>] = {};
  if constexpr (C == SqCodes::Nibbles) {
    std::memcpy(bytes, code + i / 2, (rest + 1) / 2);
    if (rest % 2 != 0) {
      bytes[rest / 2] &= 0x0F;
    }
  } else {
    std::memcpy(bytes, code + 2 * i, 2 * rest);
  }
  SqLoad<C>(bytes, 0, out);
}

template<SqKind K, typename F, size_t NQ, size_t NC>
IRS_FORCE_INLINE void SqTile(const SqWeights* const* w,
                             const uint8_t* const* codes, size_t d,
                             score_t* out, size_t stride) noexcept {
  constexpr SqCodes kCodes = CodesOf(K);
  constexpr bool kDiff = K == SqKind::HalvesL2 || K == SqKind::BHalvesL2;
  constexpr bool kSquares =
    K == SqKind::NibblesL2 || K == SqKind::NibblesL2Uniform;
  constexpr size_t kN = simd::kLanes<F>;
  const float* b = w[0]->b.data();
  F acc[NQ][NC];
  F sq[NC];
  for (size_t k = 0; k < NC; ++k) {
    for (size_t q = 0; q < NQ; ++q) {
      acc[q][k] = F{};
    }
    sq[k] = F{};
  }
  const auto step = [&](size_t i, const F* c) IRS_FORCE_INLINE {
    if constexpr (K == SqKind::NibblesL2) {
      F vb;
      std::memcpy(&vb, b + i, sizeof vb);
      for (size_t k = 0; k < NC; ++k) {
        sq[k] += vb * c[k] * c[k];
      }
    } else if constexpr (K == SqKind::NibblesL2Uniform) {
      for (size_t k = 0; k < NC; ++k) {
        sq[k] += c[k] * c[k];
      }
    }
    for (size_t q = 0; q < NQ; ++q) {
      F va;
      std::memcpy(&va, w[q]->a.data() + i, sizeof va);
      for (size_t k = 0; k < NC; ++k) {
        if constexpr (kDiff) {
          const F t = va - c[k];
          acc[q][k] += t * t;
        } else {
          acc[q][k] += va * c[k];
        }
      }
    }
  };
  size_t i = 0;
  for (; i + kN <= d; i += kN) {
    F c[NC];
    for (size_t k = 0; k < NC; ++k) {
      SqLoad<kCodes>(codes[k], i, c[k]);
    }
    step(i, c);
  }
  if (i < d) {
    F c[NC];
    for (size_t k = 0; k < NC; ++k) {
      SqLoadTail<kCodes>(codes[k], i, d, c[k]);
    }
    step(i, c);
  }
  if constexpr (NC % 4 == 0) {
    for (size_t k = 0; k < NC; k += 4) {
      simd::F32x4 squares{};
      if constexpr (kSquares) {
        squares = simd::ReduceAdd4(sq[k], sq[k + 1], sq[k + 2], sq[k + 3]);
        if constexpr (K == SqKind::NibblesL2Uniform) {
          squares *= w[0]->uniform_sq;
        }
      }
      for (size_t q = 0; q < NQ; ++q) {
        simd::F32x4 r = simd::ReduceAdd4(acc[q][k], acc[q][k + 1],
                                         acc[q][k + 2], acc[q][k + 3]) +
                        w[q]->bias;
        if constexpr (kSquares) {
          r += squares;
        }
        if constexpr (IsL2(K)) {
          r = -r;
        }
        std::memcpy(out + q * stride + k, &r, sizeof r);
      }
    }
  } else {
    for (size_t k = 0; k < NC; ++k) {
      float squares = 0;
      if constexpr (kSquares) {
        squares = simd::ReduceAdd(sq[k]);
        if constexpr (K == SqKind::NibblesL2Uniform) {
          squares *= w[0]->uniform_sq;
        }
      }
      for (size_t q = 0; q < NQ; ++q) {
        float r = simd::ReduceAdd(acc[q][k]) + w[q]->bias;
        if constexpr (kSquares) {
          r += squares;
        }
        if constexpr (IsL2(K)) {
          r = -r;
        }
        out[q * stride + k] = r;
      }
    }
  }
}

template<typename F, size_t NQ>
constexpr size_t SqCodesPerTile() noexcept {
  if constexpr (simd::kLanes<F> == 8) {
    return NQ == 1 ? 4 : 2;
  } else {
    return NQ == 1 ? 8 : 4;
  }
}

template<SqKind K, typename F, size_t NQ>
IRS_FORCE_INLINE void SqGroup(const SqWeights* const* w,
                              const uint8_t* const* codes, size_t d, size_t n,
                              size_t i, size_t m, score_t* out,
                              score_t* tile) noexcept {
  constexpr size_t kNC = SqCodesPerTile<F, NQ>();
  const bool full = m == kSqTile;
  score_t* dst = full ? out + i : tile;
  const size_t stride = full ? n : kSqTile;
  for (size_t k = 0; k < kSqTile; k += kNC) {
    SqTile<K, F, NQ, kNC>(w, codes + k, d, dst + k, stride);
  }
  if (!full) {
    for (size_t q = 0; q < NQ; ++q) {
      for (size_t k = 0; k < m; ++k) {
        out[q * n + i + k] = tile[q * kSqTile + k];
      }
    }
  }
}

template<SqKind K, typename F, bool kGathered>
IRS_FORCE_INLINE void SqScoreRows(std::span<const SqWeights* const> w,
                                  const SqRows& rows, size_t d,
                                  score_t* out) noexcept {
  const size_t n = rows.n;
  const auto row = [&](size_t j) IRS_FORCE_INLINE {
    const size_t at = kGathered ? size_t{rows.ids[j]} : j;
    return reinterpret_cast<const uint8_t*>(rows.base + at * rows.stride);
  };
  const size_t head = std::min(rows.stride, kSq8PrefetchBytes);
  const auto prefetch = [&](size_t j) IRS_FORCE_INLINE {
    if (j < n) {
      const auto* p = row(j);
      for (size_t off = 0; off < head; off += 64) {
        __builtin_prefetch(p + off, 0, 1);
      }
    }
  };
  if constexpr (kGathered) {
    for (size_t j = 0; j < std::min(n, kSq8Ahead); ++j) {
      prefetch(j);
    }
  }
  const size_t groups = w.size() / kSqQueries;
  const size_t rest_first = groups * kSqQueries;
  Resolve<SqRestAxis>(w.size() - rest_first, [&]<size_t R> IRS_FORCE_INLINE {
    score_t tile[kSqQueries * kSqTile];
    for (size_t i = 0; i < n; i += kSqTile) {
      if constexpr (kGathered) {
        for (size_t j = i + kSq8Ahead; j < i + kSq8Ahead + kSqTile; ++j) {
          prefetch(j);
        }
      }
      const size_t m = std::min(kSqTile, n - i);
      const uint8_t* codes[kSqTile];
      for (size_t k = 0; k < kSqTile; ++k) {
        codes[k] = row(k < m ? i + k : i);
      }
      for (size_t g = 0; g < groups; ++g) {
        SqGroup<K, F, kSqQueries>(w.data() + g * kSqQueries, codes, d, n, i, m,
                                  out + g * kSqQueries * n, tile);
      }
      if constexpr (R != 0) {
        SqGroup<K, F, R>(w.data() + rest_first, codes, d, n, i, m,
                         out + rest_first * n, tile);
      }
    }
  });
}

template<SqKind K, bool kGathered>
IRS_TARGET_AVX512 void SqScore512(std::span<const SqWeights* const> w,
                                  const SqRows& rows, size_t d,
                                  score_t* out) noexcept {
  SqScoreRows<K, simd::F32x16, kGathered>(w, rows, d, out);
}

void SqScore(SqKind kind, std::span<const SqWeights* const> w,
             const SqRows& rows, size_t d, score_t* out) noexcept {
  SDB_ASSERT(!w.empty());
  Resolve<EnumAxis<SqKind>>(kind, [&]<SqKind K> IRS_FORCE_INLINE {
    Resolve<BoolAxis>(rows.ids != nullptr, [&]<bool G> IRS_FORCE_INLINE {
#if defined(__x86_64__)
      if (HasAvx512()) {
        SqScore512<K, G>(w, rows, d, out);
        return;
      }
      SqScoreRows<K, simd::F32x8, G>(w, rows, d, out);
#elif defined(__aarch64__)
      SqScoreRows<K, simd::F32x4, G>(w, rows, d, out);
#else
      SqScoreRows<K, simd::F32x8, G>(w, rows, d, out);
#endif
    });
  });
}

class ScalarQuantizerWriter final : public QuantizerWriter {
 public:
  ScalarQuantizerWriter(uint32_t d, VectorQuantization quant)
    : _d{d},
      _quant{quant},
      _sq{d, FaissScalarType(quant)},
      _vmin(d, std::numeric_limits<float>::max()),
      _vmax(d, std::numeric_limits<float>::lowest()) {
    _sq.trained.assign(TrainedSize(_quant, _d), 0.f);
  }

  static size_t TrainedSize(VectorQuantization quant, uint32_t d) noexcept {
    if (IsHalfFloat(quant)) {
      return 0;
    }
    return IsUniformScalar(quant) ? 2 : 2 * static_cast<size_t>(d);
  }

  size_t TrainSamples(size_t /*rows*/) const noexcept final {
    return IsHalfFloat(_quant) ? 0 : kTrainStreaming;
  }

  void Train(const float* vecs, size_t n) final {
    if (n == 0 || IsHalfFloat(_quant)) {
      return;
    }
    for (size_t i = 0; i < n; ++i) {
      const float* v = vecs + i * _d;
      for (uint32_t j = 0; j < _d; ++j) {
        _vmin[j] = std::min(_vmin[j], v[j]);
        _vmax[j] = std::max(_vmax[j], v[j]);
      }
    }
    if (IsUniformScalar(_quant)) {
      const float lo = *std::min_element(_vmin.begin(), _vmin.end());
      const float hi = *std::max_element(_vmax.begin(), _vmax.end());
      _sq.trained[0] = lo;
      _sq.trained[1] = hi - lo;
      return;
    }
    for (uint32_t j = 0; j < _d; ++j) {
      _sq.trained[j] = _vmin[j];
      _sq.trained[_d + j] = _vmax[j] - _vmin[j];
    }
  }

  PayloadBlockSetting BlockSetting() const noexcept final {
    return {.group_size = 1,
            .record_size = static_cast<uint32_t>(_sq.code_size)};
  }

  void Encode(duckdb::WriteStream& out, const float* vecs, size_t n) final {
    if (_codes.empty()) {
      _codes.resize(kEncodeTile * _sq.code_size);
    }
    for (size_t off = 0; off < n; off += kEncodeTile) {
      const size_t count = std::min(kEncodeTile, n - off);
      _sq.compute_codes(vecs + off * _d, _codes.data(), count);
      out.WriteData(_codes.data(), count * _sq.code_size);
    }
  }

  bool EncodeInto(byte_type* dst, const float* vecs, size_t n) final {
    _sq.compute_codes(vecs, dst, n);
    return true;
  }

  void Finish(duckdb::WriteStream& /*out*/) final {}

  void Serialize(duckdb::WriteStream& out) const final {
    const auto bytes = FloatSpan(_sq.trained);
    out.Write<uint64_t>(bytes.size());
    if (!bytes.empty()) {
      out.WriteData(bytes.data(), bytes.size());
    }
  }

  VectorQuantization Kind() const noexcept final { return _quant; }

 private:
  uint32_t _d;
  VectorQuantization _quant;
  faiss::ScalarQuantizer _sq;
  std::vector<float> _vmin;
  std::vector<float> _vmax;
  std::vector<uint8_t> _codes;
};

class ScalarQuantizerCodeBound final : public QuantizerCodeBound {
 public:
  ScalarQuantizerCodeBound(const faiss::ScalarQuantizer& sq,
                           std::span<const float> query, VectorMetric metric)
    : _l2{metric == VectorMetric::L2Sqr} {
    faiss::scalar_quantizer::sq8_batch_train(sq, query.data(), _l2,
                                             /*integer=*/false, _weights);
    const size_t d = sq.d;
    const bool uniform =
      sq.qtype == faiss::ScalarQuantizer::QuantizerType::QT_8bit_uniform;
    const float* vmin = sq.trained.data();
    const float* vdiff = sq.trained.data() + (uniform ? 1 : d);
    const size_t stride = uniform ? 0 : 1;
    double coded = std::abs(static_cast<double>(_weights.bias));
    double stored = 0;
    double error = 0;
    double radius = 0;
    for (size_t i = 0; i < d; ++i) {
      const double lo = vmin[i * stride];
      const double span = vdiff[i * stride];
      const double half = span / 510 + 3 * kUnit * span;
      coded += 255 * std::abs(static_cast<double>(_weights.a[i]));
      if (_l2) {
        coded += span * span;
        radius += half * half;
      } else {
        const double q = std::abs(static_cast<double>(query[i]));
        stored += q * (std::max(std::abs(lo), std::abs(lo + span)) + half);
        error += q * half;
      }
    }
    if (_l2) {
      _round = Gamma(d + 4) * coded;
      _radius = std::sqrt(radius);
      _relative = Gamma(d + 4);
      return;
    }
    _margin = error + Gamma(d + 4) * coded + Gamma(d + 2) * stored;
    if (metric == VectorMetric::Cosine) {
      _margin += 2 * Gamma(d + 4) * stored + 3 * Gamma(2 * d + 8);
    }
  }

  void Score(const byte_type* base, uint32_t record_size,
             std::span<const uint32_t> ids, score_t* out) const final {
    const Sq8Weights* one = &_weights;
    Sq8Score(
      {&one, 1},
      [&](size_t j) {
        return base + static_cast<size_t>(ids[j]) * record_size;
      },
      ids.size(), out);
  }

  void Bounds(std::span<const score_t> scores, score_t* lower,
              score_t* upper) const noexcept final {
    for (size_t i = 0; i < scores.size(); ++i) {
      const double s = scores[i];
      if (std::isnan(s)) {
        lower[i] = -std::numeric_limits<score_t>::infinity();
        upper[i] = std::numeric_limits<score_t>::infinity();
        continue;
      }
      if (!_l2) {
        lower[i] = Down(s - _margin);
        upper[i] = Up(s + _margin);
        continue;
      }
      const double near =
        std::max(0.0, std::sqrt(std::max(0.0, -s - _round)) - _radius);
      const double far = std::sqrt(std::max(0.0, -s + _round)) + _radius;
      lower[i] = Down(-(far * far) * (1 + _relative));
      upper[i] = Up(-(near * near) * (1 - _relative));
    }
  }

 private:
  static constexpr double kUnit = std::numeric_limits<float>::epsilon() / 2;

  static double Gamma(size_t n) noexcept {
    const double nu = static_cast<double>(n) * kUnit;
    return nu / (1 - nu);
  }

  static score_t Down(double v) noexcept {
    return std::nextafter(static_cast<score_t>(v),
                          -std::numeric_limits<score_t>::infinity());
  }

  static score_t Up(double v) noexcept {
    return std::nextafter(static_cast<score_t>(v),
                          std::numeric_limits<score_t>::infinity());
  }

  Sq8Weights _weights;
  double _margin = 0;
  double _round = 0;
  double _radius = 0;
  double _relative = 0;
  bool _l2;
};

template<VectorMetric M>
class ScalarQuantizerStats final : public QuantizerStats {
 public:
  ScalarQuantizerStats(uint32_t d, VectorQuantization quant,
                       std::span<const byte_type> stats)
    : _sq{d, FaissScalarType(quant)}, _quant{quant} {
    _sq.trained.assign(ScalarQuantizerWriter::TrainedSize(quant, d), 0.f);
    const size_t want = _sq.trained.size() * sizeof(float);
    SDB_ASSERT(stats.size() >= want);
    if (want != 0) {
      std::memcpy(_sq.trained.data(), stats.data(), want);
    }
  }

  VectorQuantization Kind() const noexcept final { return _quant; }

  std::shared_ptr<const QuantizerCodebook> MakeCodebook(
    std::span<const float> query) const final;

  std::shared_ptr<const QuantizerCodeBound> MakeCodeBound(
    std::span<const float> query, VectorMetric metric) const final {
    const auto qt = _sq.qtype;
    if ((qt != faiss::ScalarQuantizer::QuantizerType::QT_8bit &&
         qt != faiss::ScalarQuantizer::QuantizerType::QT_8bit_uniform) ||
        _sq.code_size != _sq.d || query.size() != _sq.d ||
        (metric != VectorMetric::L2Sqr &&
         metric != VectorMetric::InnerProduct &&
         metric != VectorMetric::Cosine)) {
      return nullptr;
    }
    return std::make_shared<const ScalarQuantizerCodeBound>(_sq, query, metric);
  }

  const faiss::ScalarQuantizer& Sq() const noexcept { return _sq; }

 private:
  faiss::ScalarQuantizer _sq;
  VectorQuantization _quant;
};

template<VectorMetric M>
class ScalarQuantizerCodebook final : public QuantizerCodebook {
 public:
  ScalarQuantizerCodebook(std::shared_ptr<const ScalarQuantizerStats<M>> stats,
                          std::span<const float> query)
    : _stats{std::move(stats)}, _query(query.begin(), query.end()) {}

  std::unique_ptr<QuantizerReader> MakeReader() const final;

  const faiss::ScalarQuantizer& Sq() const noexcept { return _stats->Sq(); }
  std::span<const float> Query() const noexcept { return _query; }

 private:
  std::shared_ptr<const ScalarQuantizerStats<M>> _stats;
  std::vector<float> _query;
};

template<VectorMetric M>
class ScalarQuantizerReader final : public QuantizerReader {
 public:
  ScalarQuantizerReader(std::shared_ptr<const ScalarQuantizerCodebook<M>> cb)
    : _cb{std::move(cb)} {
    _dc.reset(_cb->Sq().get_distance_computer(
      M == VectorMetric::L2Sqr ? faiss::MetricType::METRIC_L2
                               : faiss::MetricType::METRIC_INNER_PRODUCT));
    _dc->code_size = _cb->Sq().code_size;
    _dc->set_query(_cb->Query().data());
    PrepareFast(_cb->Query(), /*integer=*/true);
    _query = _cb->Query();
    PrepareErrors();
  }

  PayloadBlockSetting BlockSetting() const noexcept final {
    return {.group_size = 1,
            .record_size = static_cast<uint32_t>(_cb->Sq().code_size)};
  }

  void StartCluster(const float* /*centroid*/) final {}

  bool ComputeBlocks(std::span<QuantizerReader* const> readers,
                     std::span<const byte_type> block,
                     std::span<const score_t> thresholds, score_t* out,
                     uint8_t* marks) final {
    const size_t cs = _cb->Sq().code_size;
    SDB_ASSERT(block.size() % cs == 0);
    if (_joint) {
      _sq_peers.clear();
      for (auto* reader : readers) {
        auto& peer = static_cast<ScalarQuantizerReader&>(*reader);
        SDB_ASSERT(peer._joint == _joint);
        _sq_peers.push_back(&peer._sq);
      }
      SqScore(*_joint, _sq_peers,
              {.base = block.data(),
               .stride = cs,
               .ids = nullptr,
               .n = block.size() / cs},
              _cb->Sq().d, out);
      return false;
    }
    if (!_fast) {
      return QuantizerReader::ComputeBlocks(readers, block, thresholds, out,
                                            marks);
    }
    _peers.clear();
    for (auto* reader : readers) {
      auto& peer = static_cast<ScalarQuantizerReader&>(*reader);
      SDB_ASSERT(peer._fast);
      SDB_ASSERT(&peer._cb->Sq() == &_cb->Sq());
      _peers.push_back(&peer._weights);
    }
    const byte_type* c = block.data();
    Sq8Score(
      _peers, [&](size_t j) { return c + j * cs; }, block.size() / cs, out);
    return false;
  }

  void ComputeBlock(std::span<const byte_type> block, score_t /*threshold*/,
                    score_t* out) final {
    SDB_ASSERT(_dc);
    const size_t cs = _cb->Sq().code_size;
    SDB_ASSERT(block.size() % cs == 0);
    const size_t n = block.size() / cs;
    const byte_type* c = block.data();
    if (_fast) {
      const Sq8Weights* one = &_weights;
      Sq8Score({&one, 1}, [&](size_t j) { return c + j * cs; }, n, out);
      return;
    }
    if (_joint) {
      const SqWeights* one = &_sq;
      SqScore(*_joint, {&one, 1},
              {.base = c, .stride = cs, .ids = nullptr, .n = n}, _cb->Sq().d,
              out);
      return;
    }
    size_t i = 0;
    for (; i + 4 <= n; i += 4) {
      _dc->distance_to_code_batch_4(c + i * cs, c + (i + 1) * cs,
                                    c + (i + 2) * cs, c + (i + 3) * cs, out[i],
                                    out[i + 1], out[i + 2], out[i + 3]);
    }
    for (; i < n; ++i) {
      out[i] = _dc->distance_to_code(c + i * cs);
    }
    if constexpr (M == VectorMetric::L2Sqr) {
      for (i = 0; i < n; ++i) {
        out[i] = -out[i];
      }
    }
  }

  void ComputeGathered(const byte_type* base, uint32_t record_size,
                       std::span<const uint32_t> ids, score_t /*threshold*/,
                       score_t* out) final {
    SDB_ASSERT(_dc);
    const auto row = [&](size_t j) {
      return base + static_cast<size_t>(ids[j]) * record_size;
    };
    const size_t n = ids.size();
    if (_fast) {
      const Sq8Weights* one = &_weights;
      Sq8Score({&one, 1}, row, n, out);
      return;
    }
    if (_joint) {
      const SqWeights* one = &_sq;
      SqScore(*_joint, {&one, 1},
              {.base = base, .stride = record_size, .ids = ids.data(), .n = n},
              _cb->Sq().d, out);
      return;
    }
    for (size_t j = 0; j < n; ++j) {
      __builtin_prefetch(row(j), 0, 3);
      __builtin_prefetch(row(j) + record_size - 1, 0, 3);
    }
    size_t i = 0;
    for (; i + 4 <= n; i += 4) {
      _dc->distance_to_code_batch_4(row(i), row(i + 1), row(i + 2), row(i + 3),
                                    out[i], out[i + 1], out[i + 2], out[i + 3]);
    }
    for (; i < n; ++i) {
      out[i] = _dc->distance_to_code(row(i));
    }
    if constexpr (M == VectorMetric::L2Sqr) {
      for (i = 0; i < n; ++i) {
        out[i] = -out[i];
      }
    }
  }

  bool ComputeGatheredBounded(const byte_type* base, uint32_t record_size,
                              std::span<const uint32_t> ids,
                              const QuantizerLevelBound& bound,
                              score_t threshold, score_t* out) final {
    if constexpr (M != VectorMetric::InnerProduct) {
      return false;
    }
    const auto& sq = _cb->Sq();
    if (!_fast || _weights.l2 || sq.qtype != faiss::ScalarQuantizer::QT_8bit ||
        bound.width == 0 || bound.width % 32 != 0 || bound.query_step == 0 ||
        bound.width % bound.query_step != 0 || !bound.rows) {
      return false;
    }
    const auto d = static_cast<uint32_t>(sq.d);
    const uint32_t levels = (d + bound.width - 1) / bound.width;
    if (_level_bias.size() != levels) {
      const float* vmin = sq.trained.data();
      const float* vdiff = sq.trained.data() + d;
      const auto q = _query;
      _level_bias.assign(levels, 0.f);
      double acc = 0;
      for (uint32_t j = 0; j < d; ++j) {
        if (j % bound.width == 0) {
          _level_bias[j / bound.width] = static_cast<float>(acc);
        }
        acc += double{q[j]} * (vmin[j] + 0.5f * (vdiff[j] / 255.f));
      }
    }
    const Sq8Levels lv{.a = _weights.a.data(),
                       .d = d,
                       .width = bound.width,
                       .query_step = bound.query_step,
                       .bias = _weights.bias,
                       .level_bias = _level_bias.data(),
                       .query = bound.query.data()};
#if defined(__x86_64__)
    const bool wide = HasAvx512Vnni();
#endif
    const uint8_t* codes[kSq8LevelRows];
    const float* tails[kSq8LevelRows];
    for (size_t first = 0; first < ids.size(); first += kSq8LevelRows) {
      const size_t n = std::min(kSq8LevelRows, ids.size() - first);
      for (size_t i = 0; i < n; ++i) {
        const auto id = static_cast<size_t>(ids[first + i]);
        codes[i] = reinterpret_cast<const uint8_t*>(base) + id * record_size;
        tails[i] = bound.rows + id * bound.row_stride;
      }
      const Sq8LevelRows rows{.codes = codes,
                              .tails = tails,
                              .tail_stride = bound.row_stride,
                              .n = n};
#if defined(__x86_64__)
      if (wide) {
        Sq8ScoreLevels512(lv, rows, threshold, out + first);
        continue;
      }
#endif
      Sq8ScoreLevels(lv, rows, threshold, out + first);
    }
    return true;
  }

  bool Decode(const byte_type* code, float* out) const final {
    _cb->Sq().decode(code, out, 1);
    return true;
  }

  void ScoreErrors(const byte_type* base, uint32_t record_size,
                   std::span<const uint32_t> ids, std::span<score_t> scores,
                   score_t* errors) final {
    Errors(
      [&](size_t i) {
        return base + static_cast<size_t>(ids[i]) * record_size;
      },
      scores.first(ids.size()), errors);
  }

  void BlockErrors(std::span<const byte_type> block, std::span<score_t> scores,
                   score_t* errors) final {
    const size_t cs = _cb->Sq().code_size;
    Errors([&](size_t i) { return block.data() + i * cs; }, scores, errors);
  }

  bool SetQuery(std::span<const float> query) final {
    SDB_ASSERT(_dc);
    SDB_ASSERT(query.size() == _cb->Sq().d);
    _dc->set_query(query.data());
    PrepareFast(query, /*integer=*/false);
    _own_query.assign(query.begin(), query.end());
    _query = _own_query;
    _level_bias.clear();
    PrepareErrors();
    return true;
  }

 private:
  template<typename Row>
  void Errors(Row row, std::span<score_t> scores, score_t* errors) {
    using QT = faiss::ScalarQuantizer::QuantizerType;
    const auto& sq = _cb->Sq();
    const size_t d = sq.d;
    const size_t n = scores.size();
    if (sq.qtype == QT::QT_fp16 || sq.qtype == QT::QT_bf16) {
      const double unit = sq.qtype == QT::QT_fp16 ? 0x1p-11 : 0x1p-8;
      _decoded.resize(d);
      for (size_t i = 0; i < n; ++i) {
        sq.decode(row(i), _decoded.data(), 1);
        double var = 0;
        for (size_t j = 0; j < d; ++j) {
          const double x = _decoded[j];
          const double w = M == VectorMetric::L2Sqr ? 2.0 * (_query[j] - x)
                                                    : double{_query[j]};
          var += w * w * x * x;
        }
        errors[i] = static_cast<score_t>(unit * std::sqrt(var / 3.0));
      }
      return;
    }
    if constexpr (M == VectorMetric::L2Sqr) {
      for (size_t i = 0; i < n; ++i) {
        errors[i] = std::sqrt(std::max(0.f, -scores[i]) * _error_unit);
      }
    } else {
      std::fill_n(errors, n, _error_unit);
    }
  }

  void PrepareErrors() {
    using QT = faiss::ScalarQuantizer::QuantizerType;
    const auto& sq = _cb->Sq();
    if (sq.qtype == QT::QT_fp16 || sq.qtype == QT::QT_bf16) {
      return;
    }
    const size_t d = sq.d;
    const bool uniform =
      sq.qtype == QT::QT_8bit_uniform || sq.qtype == QT::QT_4bit_uniform;
    const bool wide =
      sq.qtype == QT::QT_8bit || sq.qtype == QT::QT_8bit_uniform;
    const double levels = wide ? 255.0 : 15.0;
    const float* vdiff = sq.trained.data() + (uniform ? 1 : d);
    double steps = 0;
    double weighted = 0;
    for (size_t j = 0; j < d; ++j) {
      const double step = vdiff[uniform ? 0 : j] / levels;
      steps += step * step;
      weighted += double{_query[j]} * _query[j] * step * step;
    }
    if constexpr (M == VectorMetric::L2Sqr) {
      _error_unit = static_cast<float>(steps / (3.0 * static_cast<double>(d)));
      return;
    }
    double var = weighted / 12.0;
    if (const double unit = uniform ? vdiff[0] / 255.0 : 1.0;
        _fast && _weights.int_ip() && unit > 0) {
      const double t = _weights.int_dot_scale / unit;
      const double mid = _weights.int_sum_scale / unit;
      double rounding = 0;
      for (size_t j = 0; j < d; ++j) {
        const double src = uniform ? double{_query[j]} : double{_weights.a[j]};
        const double e = _weights.uq[j] * t + mid - src;
        rounding += e * e;
      }
      var += unit * unit * (255.0 * 255.0 / 3.0) * rounding;
    }
    _error_unit = static_cast<float>(std::sqrt(var));
  }

  void PrepareFast(std::span<const float> query, bool integer) {
    const auto qt = _cb->Sq().qtype;
    _fast = (qt == faiss::ScalarQuantizer::QT_8bit ||
             qt == faiss::ScalarQuantizer::QT_8bit_uniform) &&
            _cb->Sq().code_size == _cb->Sq().d;
    if (_fast) {
      faiss::scalar_quantizer::sq8_batch_train(
        _cb->Sq(), query.data(), M == VectorMetric::L2Sqr, integer, _weights);
      return;
    }
    _joint = SqKindOf(_cb->Sq(), M == VectorMetric::L2Sqr);
    if (_joint) {
      SqTrain(_cb->Sq(), *_joint, query, _sq);
    }
  }

  std::shared_ptr<const ScalarQuantizerCodebook<M>> _cb;
  std::unique_ptr<faiss::ScalarQuantizer::SQDistanceComputer> _dc;
  Sq8Weights _weights;
  std::vector<const Sq8Weights*> _peers;
  std::optional<SqKind> _joint;
  SqWeights _sq;
  std::vector<const SqWeights*> _sq_peers;
  std::vector<float> _own_query;
  std::span<const float> _query;
  std::vector<float> _level_bias;
  std::vector<float> _decoded;
  float _error_unit = 0.f;
  bool _fast = false;
};

template<VectorMetric M>
std::unique_ptr<QuantizerReader> ScalarQuantizerCodebook<M>::MakeReader()
  const {
  return MakeReaderT<ScalarQuantizerCodebook<M>, ScalarQuantizerReader<M>>(
    this);
}

template<VectorMetric M>
std::shared_ptr<const QuantizerCodebook> ScalarQuantizerStats<M>::MakeCodebook(
  std::span<const float> query) const {
  return MakeCodebookT<ScalarQuantizerStats<M>, ScalarQuantizerCodebook<M>>(
    this, query);
}

}  // namespace

std::unique_ptr<QuantizerWriter> MakeScalarWriter(uint32_t d,
                                                  VectorQuantization quant) {
  return std::make_unique<ScalarQuantizerWriter>(d, quant);
}

std::shared_ptr<const QuantizerStats> MakeScalarStats(
  VectorMetric metric, uint32_t d, VectorQuantization quant,
  std::span<const byte_type> stats) {
  return MakeStatsWithMetric<ScalarQuantizerStats>(metric, d, quant, stats);
}

}  // namespace irs::quantizers
