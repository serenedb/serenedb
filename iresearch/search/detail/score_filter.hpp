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
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/simd.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::detail {

template<bool Freqs>
IRS_FORCE_INLINE void PackKept(doc_id_t* IRS_RESTRICT docs,
                               [[maybe_unused]] uint32_t* IRS_RESTRICT freqs,
                               score_t* IRS_RESTRICT scores, uint32_t at,
                               simd::F32x8 values, uint32_t mask,
                               uint32_t& out) noexcept {
  CompressStore(docs + out, simd::Load<simd::U32x8>(docs + at), mask);
  if constexpr (Freqs) {
    CompressStore(freqs + out, simd::Load<simd::U32x8>(freqs + at), mask);
  }
  out += CompressStore(scores + out, values, mask);
}

template<bool Freqs>
IRS_FORCE_INLINE uint32_t FilterScoresImpl(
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

inline IRS_FORCE_INLINE uint32_t FilterFreqs(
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
    CompressStore(kept_docs + out, simd::Load<simd::U32x8>(docs + i), mask);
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

template<typename Docs, typename Scores>
IRS_FORCE_INLINE void MergeHits(bool required, const doc_id_t* hit_docs,
                                const uint32_t* slots,
                                const score_t* hit_scores, uint32_t hits,
                                Docs& docs, Scores& scores, uint32_t& out) {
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
