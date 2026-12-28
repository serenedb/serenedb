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
#include <cstdint>

#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::detail {

template<bool Freqs>
IRS_FORCE_INLINE void PackKept(doc_id_t* IRS_RESTRICT docs,
                               [[maybe_unused]] uint32_t* IRS_RESTRICT freqs,
                               score_t* IRS_RESTRICT scores, uint32_t at,
                               simd::F32x8 values, uint32_t mask,
                               uint32_t& out) noexcept {
  CompressStore(docs + out, simd::Load<simd::I32x8>(docs + at), mask);
  if constexpr (Freqs) {
    CompressStore(freqs + out, simd::Load<simd::U32x8>(freqs + at), mask);
  }
  out += CompressStore(scores + out, values, mask);
}

template<bool Freqs>
IRS_FORCE_INLINE uint32_t FilterScoresPortable(
  doc_id_t* IRS_RESTRICT docs, [[maybe_unused]] uint32_t* IRS_RESTRICT freqs,
  score_t* IRS_RESTRICT scores, uint32_t len, score_t bound) noexcept {
  uint32_t out = 0;
  uint32_t i = 0;
  for (; i + 32 <= len; i += 32) {
    const auto v0 = simd::Load<simd::F32x8>(scores + i);
    const auto v1 = simd::Load<simd::F32x8>(scores + i + 8);
    const auto v2 = simd::Load<simd::F32x8>(scores + i + 16);
    const auto v3 = simd::Load<simd::F32x8>(scores + i + 24);
    const auto k0 = v0 > bound;
    const auto k1 = v1 > bound;
    const auto k2 = v2 > bound;
    const auto k3 = v3 > bound;
    if (simd::MoveMask(k0 | k1 | k2 | k3) == 0) {
      continue;
    }
    PackKept<Freqs>(docs, freqs, scores, i, v0, simd::MoveMask(k0), out);
    PackKept<Freqs>(docs, freqs, scores, i + 8, v1, simd::MoveMask(k1), out);
    PackKept<Freqs>(docs, freqs, scores, i + 16, v2, simd::MoveMask(k2), out);
    PackKept<Freqs>(docs, freqs, scores, i + 24, v3, simd::MoveMask(k3), out);
  }
  for (; i + 8 <= len; i += 8) {
    const auto values = simd::Load<simd::F32x8>(scores + i);
    PackKept<Freqs>(docs, freqs, scores, i, values,
                    simd::MoveMask(values > bound), out);
  }

  for (; i != len; ++i) {
    const auto score = scores[i];
    docs[out] = docs[i];
    if constexpr (Freqs) {
      freqs[out] = freqs[i];
    }
    scores[out] = score;
    out += static_cast<uint32_t>(score > bound);
  }
  return out;
}

#if defined(__aarch64__)
template<bool Freqs>
IRS_TARGET_SVE IRS_FORCE_INLINE void PackKept(
  doc_id_t* IRS_RESTRICT docs, [[maybe_unused]] uint32_t* IRS_RESTRICT freqs,
  score_t* IRS_RESTRICT scores, uint64_t at, svfloat32_t values, svbool_t keep,
  svbool_t live, uint64_t& out) noexcept {
  CompressStore(docs + out, svld1(live, docs + at), keep);
  if constexpr (Freqs) {
    CompressStore(freqs + out, svld1(live, freqs + at), keep);
  }
  out += CompressStore(scores + out, values, keep);
}

template<bool Freqs>
IRS_TARGET_SVE inline uint32_t FilterScoresSve(doc_id_t* IRS_RESTRICT docs,
                                               uint32_t* IRS_RESTRICT freqs,
                                               score_t* IRS_RESTRICT scores,
                                               uint32_t len,
                                               score_t bound) noexcept {
  const svbool_t all = svptrue_b32();
  const uint64_t step = svcntw();
  uint64_t out = 0;
  uint64_t i = 0;
  for (; i + 4 * step <= len; i += 4 * step) {
    const auto v0 = svld1_vnum(all, scores + i, 0);
    const auto v1 = svld1_vnum(all, scores + i, 1);
    const auto v2 = svld1_vnum(all, scores + i, 2);
    const auto v3 = svld1_vnum(all, scores + i, 3);
    const auto k0 = svcmpgt(all, v0, bound);
    const auto k1 = svcmpgt(all, v1, bound);
    const auto k2 = svcmpgt(all, v2, bound);
    const auto k3 = svcmpgt(all, v3, bound);
    if (!svptest_any(
          all, svorr_z(all, svorr_z(all, k0, k1), svorr_z(all, k2, k3)))) {
      continue;
    }
    PackKept<Freqs>(docs, freqs, scores, i, v0, k0, all, out);
    PackKept<Freqs>(docs, freqs, scores, i + step, v1, k1, all, out);
    PackKept<Freqs>(docs, freqs, scores, i + 2 * step, v2, k2, all, out);
    PackKept<Freqs>(docs, freqs, scores, i + 3 * step, v3, k3, all, out);
  }
  for (; i < len; i += step) {
    const auto live = svwhilelt_b32(i, uint64_t{len});
    const auto values = svld1(live, scores + i);
    PackKept<Freqs>(docs, freqs, scores, i, values,
                    svcmpgt(live, values, bound), live, out);
  }
  return static_cast<uint32_t>(out);
}
#endif

template<bool Freqs>
IRS_FORCE_INLINE uint32_t FilterScoresImpl(doc_id_t* IRS_RESTRICT docs,
                                           uint32_t* IRS_RESTRICT freqs,
                                           score_t* IRS_RESTRICT scores,
                                           uint32_t len,
                                           score_t bound) noexcept {
#if defined(__aarch64__)
  if (HasSve()) {
    return FilterScoresSve<Freqs>(docs, freqs, scores, len, bound);
  }
#endif
  return FilterScoresPortable<Freqs>(docs, freqs, scores, len, bound);
}

inline IRS_FORCE_INLINE uint32_t FilterScores(doc_id_t* IRS_RESTRICT docs,
                                              score_t* IRS_RESTRICT scores,
                                              uint32_t len,
                                              score_t bound) noexcept {
  return FilterScoresImpl<false>(docs, nullptr, scores, len, bound);
}

inline IRS_FORCE_INLINE uint32_t FilterScores(doc_id_t* IRS_RESTRICT docs,
                                              uint32_t* IRS_RESTRICT freqs,
                                              score_t* IRS_RESTRICT scores,
                                              uint32_t len,
                                              score_t bound) noexcept {
  return FilterScoresImpl<true>(docs, freqs, scores, len, bound);
}

inline IRS_FORCE_INLINE uint32_t FilterFreqsPortable(
  const doc_id_t* IRS_RESTRICT docs, const uint32_t* IRS_RESTRICT freqs,
  uint32_t len, uint32_t least, doc_id_t* IRS_RESTRICT kept_docs,
  uint32_t* IRS_RESTRICT kept_freqs) noexcept {
  uint32_t out = 0;
  uint32_t i = 0;
  const auto edge = static_cast<int32_t>(least - 1);
  for (; i + 8 <= len; i += 8) {
    const auto values = simd::Load<simd::I32x8>(freqs + i);
    const uint32_t mask = simd::MoveMask(values > edge);
    if (mask == 0) {
      continue;
    }
    CompressStore(kept_docs + out, simd::Load<simd::I32x8>(docs + i), mask);
    out +=
      CompressStore(kept_freqs + out, std::bit_cast<simd::U32x8>(values), mask);
  }
  for (; i != len; ++i) {
    kept_docs[out] = docs[i];
    kept_freqs[out] = freqs[i];
    out += static_cast<uint32_t>(freqs[i] >= least);
  }
  return out;
}

#if defined(__aarch64__)
IRS_TARGET_SVE inline uint32_t FilterFreqsSve(
  const doc_id_t* IRS_RESTRICT docs, const uint32_t* IRS_RESTRICT freqs,
  uint32_t len, uint32_t least, doc_id_t* IRS_RESTRICT kept_docs,
  uint32_t* IRS_RESTRICT kept_freqs) noexcept {
  const uint64_t step = svcntw();
  uint64_t out = 0;
  for (uint64_t i = 0; i < len; i += step) {
    const auto live = svwhilelt_b32(i, uint64_t{len});
    const auto values = svld1(live, freqs + i);
    const auto keep = svcmpge(live, values, least);
    CompressStore(kept_docs + out, svld1(live, docs + i), keep);
    out += CompressStore(kept_freqs + out, values, keep);
  }
  return static_cast<uint32_t>(out);
}
#endif

inline IRS_FORCE_INLINE uint32_t FilterFreqs(
  const doc_id_t* IRS_RESTRICT docs, const uint32_t* IRS_RESTRICT freqs,
  uint32_t len, uint32_t least, doc_id_t* IRS_RESTRICT kept_docs,
  uint32_t* IRS_RESTRICT kept_freqs) noexcept {
#if defined(__aarch64__)
  if (HasSve()) {
    return FilterFreqsSve(docs, freqs, len, least, kept_docs, kept_freqs);
  }
#endif
  return FilterFreqsPortable(docs, freqs, len, least, kept_docs, kept_freqs);
}

template<bool Errors>
IRS_FORCE_INLINE uint32_t FilterSpreadPortable(
  const doc_id_t* IRS_RESTRICT docs, const score_t* IRS_RESTRICT scores,
  [[maybe_unused]] const score_t* IRS_RESTRICT errors,
  [[maybe_unused]] score_t width, score_t floor, uint32_t len,
  doc_id_t* IRS_RESTRICT kept_docs, score_t* IRS_RESTRICT kept_scores,
  score_t* IRS_RESTRICT kept_spread) noexcept {
  uint32_t out = 0;
  uint32_t i = 0;
  for (; i + 8 <= len; i += 8) {
    const auto score = simd::Load<simd::F32x8>(scores + i);
    simd::F32x8 spread{};
    if constexpr (Errors) {
      spread = simd::Load<simd::F32x8>(errors + i) * width;
    }
    const uint32_t mask = simd::MoveMask(~(score + spread < floor));
    if (mask == 0) {
      continue;
    }
    CompressStore(kept_docs + out, simd::Load<simd::I32x8>(docs + i), mask);
    CompressStore(kept_scores + out, score, mask);
    out += CompressStore(kept_spread + out, spread, mask);
  }
  for (; i != len; ++i) {
    score_t spread = 0.f;
    if constexpr (Errors) {
      spread = width * errors[i];
    }
    kept_docs[out] = docs[i];
    kept_scores[out] = scores[i];
    kept_spread[out] = spread;
    out += static_cast<uint32_t>(!(scores[i] + spread < floor));
  }
  return out;
}

#if defined(__aarch64__)
template<bool Errors>
IRS_TARGET_SVE inline uint32_t FilterSpreadSve(
  const doc_id_t* IRS_RESTRICT docs, const score_t* IRS_RESTRICT scores,
  [[maybe_unused]] const score_t* IRS_RESTRICT errors,
  [[maybe_unused]] score_t width, score_t floor, uint32_t len,
  doc_id_t* IRS_RESTRICT kept_docs, score_t* IRS_RESTRICT kept_scores,
  score_t* IRS_RESTRICT kept_spread) noexcept {
  const uint64_t step = svcntw();
  uint64_t out = 0;
  for (uint64_t i = 0; i < len; i += step) {
    const auto live = svwhilelt_b32(i, uint64_t{len});
    const auto score = svld1(live, scores + i);
    auto spread = svdup_f32(0.f);
    if constexpr (Errors) {
      spread = svmul_x(live, svld1(live, errors + i), width);
    }
    const auto keep =
      svnot_z(live, svcmplt(live, svadd_x(live, score, spread), floor));
    CompressStore(kept_docs + out, svld1(live, docs + i), keep);
    CompressStore(kept_scores + out, score, keep);
    out += CompressStore(kept_spread + out, spread, keep);
  }
  return static_cast<uint32_t>(out);
}
#endif

template<bool Errors>
IRS_FORCE_INLINE uint32_t FilterSpread(
  const doc_id_t* IRS_RESTRICT docs, const score_t* IRS_RESTRICT scores,
  const score_t* IRS_RESTRICT errors, score_t width, score_t floor,
  uint32_t len, doc_id_t* IRS_RESTRICT kept_docs,
  score_t* IRS_RESTRICT kept_scores,
  score_t* IRS_RESTRICT kept_spread) noexcept {
#if defined(__aarch64__)
  if (HasSve()) {
    return FilterSpreadSve<Errors>(docs, scores, errors, width, floor, len,
                                   kept_docs, kept_scores, kept_spread);
  }
#endif
  return FilterSpreadPortable<Errors>(docs, scores, errors, width, floor, len,
                                      kept_docs, kept_scores, kept_spread);
}

inline IRS_FORCE_INLINE void MergeHits(bool required, const doc_id_t* hit_docs,
                                       const uint32_t* slots,
                                       const score_t* hit_scores, uint32_t hits,
                                       doc_id_t* docs, score_t* scores,
                                       uint32_t& out) noexcept {
  if (required) {
    for (uint32_t j = 0; j != hits; ++j) {
      docs[out] = hit_docs[j];
      scores[out] = scores[slots[j]] + hit_scores[j];
      ++out;
    }
  } else {
    for (uint32_t j = 0; j != hits; ++j) {
      scores[slots[j]] += hit_scores[j];
    }
  }
}

}  // namespace irs::detail
