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
#include <utility>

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

void Sq8ScoreLevels(const Sq8Levels& lv, const Sq8LevelRows& rows,
                    score_t threshold, score_t* out) noexcept {
  Sq8ScoreLevelsOf<simd::F32x8>(lv, rows, threshold, out);
}

using faiss::scalar_quantizer::SQ8BatchWeights;

enum class SqKind : uint8_t {
  Bytes,
  BytesL2,
  BytesL2Uniform,
  Nibbles,
  NibblesL2,
  NibblesL2Uniform,
  Halves,
  HalvesL2,
  BHalves,
  BHalvesL2,
};

enum class SqCodes : uint8_t {
  Bytes,
  Nibbles,
  Halves,
  BHalves,
};

constexpr SqCodes CodesOf(SqKind kind) noexcept {
  switch (kind) {
    case SqKind::Bytes:
    case SqKind::BytesL2:
    case SqKind::BytesL2Uniform:
      return SqCodes::Bytes;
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
}

constexpr bool IsUniformL2(SqKind kind) noexcept {
  return kind == SqKind::BytesL2Uniform || kind == SqKind::NibblesL2Uniform;
}

constexpr bool HasSquares(SqKind kind) noexcept {
  return kind == SqKind::BytesL2 || kind == SqKind::NibblesL2 ||
         IsUniformL2(kind);
}

constexpr bool IsDistance(SqKind kind) noexcept {
  return kind == SqKind::HalvesL2 || kind == SqKind::BHalvesL2;
}

constexpr bool IsL2(SqKind kind) noexcept {
  return HasSquares(kind) || IsDistance(kind);
}

struct SqRows {
  const byte_type* base;
  size_t stride;
  const uint32_t* ids;
  size_t n;
};

constexpr size_t kSqQueries = 4;
constexpr size_t kSqTile = 8;
constexpr size_t kSqPad = 16;
constexpr size_t kSqAhead = 8;
constexpr size_t kSqPrefetchBytes = 128;

using SqRestAxis = ArrayAxis<std::array<size_t, kSqQueries>{0, 1, 2, 3}>;

SqKind SqKindOf(const faiss::ScalarQuantizer& sq, bool l2) {
  using QT = faiss::ScalarQuantizer::QuantizerType;
  switch (sq.qtype) {
    case QT::QT_4bit:
      return l2 ? SqKind::NibblesL2 : SqKind::Nibbles;
    case QT::QT_4bit_uniform:
      return l2 ? SqKind::NibblesL2Uniform : SqKind::Nibbles;
    case QT::QT_fp16:
      return l2 ? SqKind::HalvesL2 : SqKind::Halves;
    case QT::QT_bf16:
      return l2 ? SqKind::BHalvesL2 : SqKind::BHalves;
    case QT::QT_8bit_uniform:
      return l2 ? SqKind::BytesL2Uniform : SqKind::Bytes;
    default:
      SDB_ASSERT(sq.qtype == QT::QT_8bit);
      return l2 ? SqKind::BytesL2 : SqKind::Bytes;
  }
}

void TrainNibbles(const faiss::ScalarQuantizer& sq, const float* query,
                  SQ8BatchWeights& w) {
  const bool uniform = sq.qtype == faiss::ScalarQuantizer::QT_4bit_uniform;
  const float* vmin = sq.trained.data();
  const float* vdiff = sq.trained.data() + (uniform ? 1 : sq.d);
  const size_t stride = uniform ? 0 : 1;
  w.a.resize(sq.d);
  w.b.resize(w.l2 && !uniform ? sq.d : 0);
  double bias = 0;
  for (size_t i = 0; i < sq.d; ++i) {
    const size_t j = i * stride;
    const float s = vdiff[j] / 15.f;
    if (!w.l2) {
      bias += double{query[i]} * (vmin[j] + 0.5f * s);
      w.a[i] = query[i] * s;
      continue;
    }
    const float a = query[i] - vmin[j] - 0.5f * s;
    bias += double{a} * a;
    w.a[i] = -2.f * a * s;
    if (uniform) {
      w.uniform_sq = s * s;
    } else {
      w.b[i] = s * s;
    }
  }
  w.bias = static_cast<float>(bias);
}

void SqTrain(const faiss::ScalarQuantizer& sq, SqKind kind, const float* query,
             bool integer, SQ8BatchWeights& w) {
  w.d = sq.d;
  w.l2 = IsL2(kind);
  switch (CodesOf(kind)) {
    case SqCodes::Bytes:
      faiss::scalar_quantizer::sq8_batch_train(sq, query, w.l2, integer, w);
      break;
    case SqCodes::Nibbles:
      TrainNibbles(sq, query, w);
      break;
    case SqCodes::Halves:
    case SqCodes::BHalves:
      w.a.assign(query, query + sq.d);
      break;
  }
  const size_t padded = (sq.d + kSqPad - 1) / kSqPad * kSqPad;
  w.a.resize(padded);
  if (!w.b.empty()) {
    w.b.resize(padded);
  }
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
  constexpr bool kBytes = C == SqCodes::Bytes;
  if constexpr (kN == 4 && (kBytes || C == SqCodes::Nibbles)) {
    constexpr uint8_t kNo = 0xFF;
    constexpr uint8_t kStep = kBytes ? 1 : 0;
    constexpr simd::U8x16 kIndex{
      0,         kNo, kNo, kNo, kStep,         kNo, kNo, kNo,
      1 + kStep, kNo, kNo, kNo, 1 + 2 * kStep, kNo, kNo, kNo,
    };
    std::conditional_t<kBytes, uint32_t, uint16_t> packed;
    std::memcpy(&packed, code + (kBytes ? i : i / 2), sizeof packed);
    auto lanes = std::bit_cast<simd::U32x4>(simd::Lookup16(
      std::bit_cast<simd::U8x16>(simd::U32x4{packed}), Opaque(kIndex)));
    if constexpr (!kBytes) {
      lanes = (lanes >> simd::U32x4{0, 4, 0, 4}) & 0xF;
    }
    out = __builtin_convertvector(lanes, F);
  } else if constexpr (kBytes) {
    simd::Vec<uint8_t, kN> bytes;
    std::memcpy(&bytes, code + i, sizeof bytes);
    out = __builtin_convertvector(bytes, F);
  } else if constexpr (C == SqCodes::Nibbles) {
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
  if constexpr (C == SqCodes::Bytes) {
    std::memcpy(bytes, code + i, rest);
  } else if constexpr (C == SqCodes::Nibbles) {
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
IRS_FORCE_INLINE void SqTile(const SQ8BatchWeights* const* w,
                             const uint8_t* const* codes, size_t d,
                             score_t* out, size_t stride) noexcept {
  constexpr SqCodes kCodes = CodesOf(K);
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
    if constexpr (HasSquares(K) && !IsUniformL2(K)) {
      F vb;
      std::memcpy(&vb, b + i, sizeof vb);
      for (size_t k = 0; k < NC; ++k) {
        sq[k] += vb * c[k] * c[k];
      }
    } else if constexpr (IsUniformL2(K)) {
      for (size_t k = 0; k < NC; ++k) {
        sq[k] += c[k] * c[k];
      }
    }
    for (size_t q = 0; q < NQ; ++q) {
      F va;
      std::memcpy(&va, w[q]->a.data() + i, sizeof va);
      for (size_t k = 0; k < NC; ++k) {
        if constexpr (IsDistance(K)) {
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
      if constexpr (HasSquares(K)) {
        squares = simd::ReduceAdd4(sq[k], sq[k + 1], sq[k + 2], sq[k + 3]);
        if constexpr (IsUniformL2(K)) {
          squares *= w[0]->uniform_sq;
        }
      }
      for (size_t q = 0; q < NQ; ++q) {
        simd::F32x4 r = simd::ReduceAdd4(acc[q][k], acc[q][k + 1],
                                         acc[q][k + 2], acc[q][k + 3]) +
                        w[q]->bias;
        if constexpr (HasSquares(K)) {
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
      if constexpr (HasSquares(K)) {
        squares = simd::ReduceAdd(sq[k]);
        if constexpr (IsUniformL2(K)) {
          squares *= w[0]->uniform_sq;
        }
      }
      for (size_t q = 0; q < NQ; ++q) {
        float r = simd::ReduceAdd(acc[q][k]) + w[q]->bias;
        if constexpr (HasSquares(K)) {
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
    return NQ == 1 && simd::kLanes<F> == 16 ? 8 : 4;
  }
}

template<SqKind K, typename F, size_t NQ>
IRS_FORCE_INLINE void SqGroup(const SQ8BatchWeights* const* w,
                              const uint8_t* const* codes, size_t d, size_t m,
                              score_t* out, size_t stride,
                              score_t* tile) noexcept {
  constexpr size_t kNC = SqCodesPerTile<F, NQ>();
  const bool full = m == kSqTile;
  score_t* dst = full ? out : tile;
  const size_t dst_stride = full ? stride : kSqTile;
  for (size_t k = 0; k < kSqTile; k += kNC) {
    SqTile<K, F, NQ, kNC>(w, codes + k, d, dst + k, dst_stride);
  }
  if (!full) {
    for (size_t q = 0; q < NQ; ++q) {
      for (size_t k = 0; k < m; ++k) {
        out[q * stride + k] = tile[q * kSqTile + k];
      }
    }
  }
}

template<SqKind K, typename F, bool kGathered>
IRS_FORCE_INLINE void SqScoreRows(std::span<const SQ8BatchWeights* const> w,
                                  const SqRows& rows, score_t* out,
                                  size_t stride) noexcept {
  const size_t n = rows.n;
  const size_t d = w.front()->d;
  const auto row = [&](size_t j) IRS_FORCE_INLINE {
    const size_t at = kGathered ? size_t{rows.ids[j]} : j;
    return reinterpret_cast<const uint8_t*>(rows.base + at * rows.stride);
  };
  const size_t head = std::min(rows.stride, kSqPrefetchBytes);
  const auto prefetch = [&](size_t j) IRS_FORCE_INLINE {
    if (j < n) {
      const auto* p = row(j);
      for (size_t off = 0; off < head; off += 64) {
        __builtin_prefetch(p + off, 0, 1);
      }
    }
  };
  if constexpr (kGathered) {
    for (size_t j = 0; j < std::min(n, kSqAhead); ++j) {
      prefetch(j);
    }
  }
  const size_t groups = w.size() / kSqQueries;
  const size_t rest_first = groups * kSqQueries;
  Resolve<SqRestAxis>(w.size() - rest_first, [&]<size_t R> IRS_FORCE_INLINE {
    score_t tile[kSqQueries * kSqTile];
    for (size_t i = 0; i < n; i += kSqTile) {
      if constexpr (kGathered) {
        for (size_t j = i + kSqAhead; j < i + kSqAhead + kSqTile; ++j) {
          prefetch(j);
        }
      }
      const size_t m = std::min(kSqTile, n - i);
      const uint8_t* codes[kSqTile];
      for (size_t k = 0; k < kSqTile; ++k) {
        codes[k] = row(k < m ? i + k : i);
      }
      for (size_t g = 0; g < groups; ++g) {
        SqGroup<K, F, kSqQueries>(w.data() + g * kSqQueries, codes, d, m,
                                  out + g * kSqQueries * stride + i, stride,
                                  tile);
      }
      if constexpr (R != 0) {
        SqGroup<K, F, R>(w.data() + rest_first, codes, d, m,
                         out + rest_first * stride + i, stride, tile);
      }
    }
  });
}

template<SqKind K, bool kGathered>
IRS_TARGET_AVX512 void SqScore512(std::span<const SQ8BatchWeights* const> w,
                                  const SqRows& rows, score_t* out,
                                  size_t stride) noexcept {
  SqScoreRows<K, simd::F32x16, kGathered>(w, rows, out, stride);
}

void SqScore(SqKind kind, std::span<const SQ8BatchWeights* const> w,
             const SqRows& rows, score_t* out, size_t stride) noexcept {
  SDB_ASSERT(!w.empty());
#if defined(__x86_64__)
  if (w.front()->int_ip() && HasAvx512Vnni()) {
    for (size_t q = 0; q < w.size(); ++q) {
      faiss::scalar_quantizer::sq8_batch_score_n(
        *w[q],
        [&](size_t j) {
          return rows.base + (rows.ids ? size_t{rows.ids[j]} : j) * rows.stride;
        },
        rows.n, out + q * stride, 0);
    }
    return;
  }
#endif
  Resolve<EnumAxis<SqKind>>(kind, [&]<SqKind K> IRS_FORCE_INLINE {
    Resolve<BoolAxis>(rows.ids != nullptr, [&]<bool G> IRS_FORCE_INLINE {
#if defined(__x86_64__)
      if (HasAvx512()) {
        SqScore512<K, G>(w, rows, out, stride);
        return;
      }
      SqScoreRows<K, simd::F32x8, G>(w, rows, out, stride);
#else
      SqScoreRows<K, simd::F32x4, G>(w, rows, out, stride);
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
      const float lo = *absl::c_min_element(_vmin);
      const float hi = *absl::c_max_element(_vmax);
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
    : _l2{metric == VectorMetric::L2Sqr}, _kind{SqKindOf(sq, _l2)} {
    SqTrain(sq, _kind, query.data(), /*integer=*/false, _weights);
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
    const auto* weights = &_weights;
    SqScore(
      _kind, {&weights, 1},
      {.base = base, .stride = record_size, .ids = ids.data(), .n = ids.size()},
      out, ids.size());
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

  SQ8BatchWeights _weights;
  double _margin = 0;
  double _round = 0;
  double _radius = 0;
  double _relative = 0;
  bool _l2;
  SqKind _kind;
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
    : _cb{std::move(cb)},
      _kind{SqKindOf(_cb->Sq(), M == VectorMetric::L2Sqr)},
      _query{_cb->Query()} {
    SqTrain(_cb->Sq(), _kind, _query.data(), /*integer=*/true, _weights);
    PrepareErrors();
  }

  PayloadBlockSetting BlockSetting() const noexcept final {
    return {.group_size = 1,
            .record_size = static_cast<uint32_t>(_cb->Sq().code_size)};
  }

  void StartCluster(const float* /*centroid*/) final {}

  void StartBlocks(std::span<QuantizerReader* const> readers) final {
    _peers.clear();
    for (const auto* reader : readers) {
      const auto& peer = static_cast<const ScalarQuantizerReader&>(*reader);
      SDB_ASSERT(peer._kind == _kind);
      _peers.push_back(&peer._weights);
    }
  }

  void ComputeBlocks(std::span<QuantizerReader* const> readers,
                     std::span<const byte_type> block,
                     std::span<const score_t> /*thresholds*/, score_t* out,
                     size_t stride) final {
    SDB_ASSERT(readers.size() == _peers.size());
    SqScore(_kind, _peers, Rows(block), out, stride);
  }

  void ComputeBlock(std::span<const byte_type> block, score_t /*threshold*/,
                    score_t* out) final {
    const auto rows = Rows(block);
    const auto* weights = &_weights;
    SqScore(_kind, {&weights, 1}, rows, out, rows.n);
  }

  void ComputeGathered(const byte_type* base, uint32_t record_size,
                       std::span<const uint32_t> ids, score_t /*threshold*/,
                       score_t* out) final {
    const auto* weights = &_weights;
    SqScore(
      _kind, {&weights, 1},
      {.base = base, .stride = record_size, .ids = ids.data(), .n = ids.size()},
      out, ids.size());
  }

  bool ComputeGatheredBounded(const byte_type* base, uint32_t record_size,
                              std::span<const uint32_t> ids,
                              const QuantizerLevelBound& bound,
                              score_t threshold, score_t* out) final {
    if constexpr (M != VectorMetric::InnerProduct) {
      return false;
    }
    const auto& sq = _cb->Sq();
    if (sq.qtype != faiss::ScalarQuantizer::QT_8bit || bound.width == 0 ||
        bound.width % 32 != 0 || bound.query_step == 0 ||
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
    SDB_ASSERT(query.size() == _cb->Sq().d);
    SqTrain(_cb->Sq(), _kind, query.data(), /*integer=*/false, _weights);
    _own_query.assign(query.begin(), query.end());
    _query = _own_query;
    _level_bias.clear();
    PrepareErrors();
    return true;
  }

 private:
  SqRows Rows(std::span<const byte_type> block) const noexcept {
    const size_t cs = _cb->Sq().code_size;
    SDB_ASSERT(block.size() % cs == 0);
    return {
      .base = block.data(),
      .stride = cs,
      .ids = nullptr,
      .n = block.size() / cs,
    };
  }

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
        _weights.int_ip() && unit > 0) {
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

  std::shared_ptr<const ScalarQuantizerCodebook<M>> _cb;
  SqKind _kind;
  SQ8BatchWeights _weights;
  std::vector<const SQ8BatchWeights*> _peers;
  std::vector<float> _own_query;
  std::span<const float> _query;
  std::vector<float> _level_bias;
  std::vector<float> _decoded;
  float _error_unit = 0.f;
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
