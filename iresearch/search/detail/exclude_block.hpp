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
#include <cstdint>
#include <type_traits>

#include "iresearch/index/docs_mask/base.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/empty.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/simd.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::detail {

template<typename Excludes>
IRS_FORCE_INLINE bool IsExcluded(Excludes& excludes, doc_id_t doc) {
  if constexpr (requires { excludes.Test(doc); }) {
    return excludes.Test(doc);
  } else {
    return excludes.Probe(doc) == doc;
  }
}

template<typename Excludes>
IRS_FORCE_INLINE uint32_t ExcludeWords(const Excludes& excludes,
                                       doc_id_t* IRS_RESTRICT docs,
                                       score_t* IRS_RESTRICT scores, uint32_t i,
                                       uint32_t len) {
  uint32_t kept = i;
  if constexpr (simd::kNativeMoveMask) {
    static_assert(Excludes::kBits == 64);
    const auto count = excludes.WordCount();
    SDB_ASSERT(count != 0);
    const auto* const words = excludes.Words();
    auto* const scores_bits = reinterpret_cast<uint32_t*>(scores);
    const auto test = [](simd::U32x4 rel, uint64_t word0,
                         uint64_t word1) IRS_FORCE_INLINE {
      constexpr uint64_t kLow = Excludes::kBits - 1;
      const auto at = __builtin_convertvector(rel, simd::U64x4);
      const auto high = std::bit_cast<simd::U64x4>(at > kLow);
      const auto word =
        ((simd::U64x4{} + word1) & high) | ((simd::U64x4{} + word0) & ~high);
      return uint32_t{simd::MoveMask(((word >> (at & kLow)) & 1) != 0)};
    };
    while (i + 8 <= len) {
      const auto first = docs[i] - Excludes::kMin;
      const auto w = first / Excludes::kBits;
      if ((docs[i + 7] - Excludes::kMin) / Excludes::kBits - w > 1) {
        for (const auto end = i + 8; i != end; ++i) {
          const auto doc = docs[i];
          docs[kept] = doc;
          scores[kept] = scores[i];
          kept += static_cast<uint32_t>(!excludes.Test(doc));
        }
        continue;
      }
      const uint64_t word0 = w < count ? words[w] : 0;
      const uint64_t word1 = w + 1 < count ? words[w + 1] : 0;
      const auto doc = simd::Load<simd::U32x8>(docs + i);
      const auto score = simd::Load<simd::U32x8>(scores_bits + i);
      const auto rel = std::bit_cast<std::array<simd::U32x4, 2>>(
        doc - static_cast<uint32_t>(Excludes::kMin + w * Excludes::kBits));
      const uint32_t hit =
        test(rel[0], word0, word1) | test(rel[1], word0, word1) << 4;
      const auto keep = ~hit & 0xFF;
      CompressStore(docs + kept, doc, keep);
      kept += CompressStore(scores_bits + kept, score, keep);
      i += 8;
    }
  }
  for (; i != len; ++i) {
    const auto doc = docs[i];
    docs[kept] = doc;
    scores[kept] = scores[i];
    kept += static_cast<uint32_t>(!excludes.Test(doc));
  }
  return kept;
}

template<typename Excludes>
inline constexpr bool kSkipsExcluded = false;

template<MaskKind K>
inline constexpr bool kSkipsExcluded<DocsMask<K>> =
  docs_mask::Plural(K) != MaskKind::Bitsets;

template<typename Excludes, typename Lead>
IRS_FORCE_INLINE bool SkipSpan(Excludes& excludes, Lead& lead, doc_id_t& doc) {
  if constexpr (kSkipsExcluded<Excludes>) {
    if (const auto live = excludes.NextLive(doc); live != doc) {
      doc = lead.Seek(live);
      return true;
    }
  }
  return false;
}

template<typename Excludes>
IRS_FORCE_INLINE bool Kept(Excludes& excludes, doc_id_t doc) {
  if constexpr (kSkipsExcluded<Excludes> ||
                std::is_same_v<Excludes, utils::Empty>) {
    return true;
  } else {
    return !IsExcluded(excludes, doc);
  }
}

template<typename Excludes, typename Lead>
IRS_FORCE_INLINE bool SkipExcluded(Excludes& excludes, Lead& lead,
                                   doc_id_t& doc) {
  if (SkipSpan(excludes, lead, doc)) {
    return true;
  }
  if (!Kept(excludes, doc)) {
    doc = lead.Next();
    return true;
  }
  return false;
}

template<typename Excludes>
IRS_FORCE_INLINE uint32_t ExcludeBlock(Excludes& excludes,
                                       doc_id_t* IRS_RESTRICT docs,
                                       score_t* IRS_RESTRICT scores,
                                       uint32_t len) {
  if constexpr (requires { excludes.FilterBlock(docs, scores, len); }) {
    return excludes.FilterBlock(docs, scores, len);
  } else {
    if (len == 0) {
      return len;
    }
    const auto next = excludes.Probe(docs[0]);
    if (next > docs[len - 1]) {
      return len;
    }
    uint32_t i = 0;
    for (auto step = std::bit_floor(len); step != 0; step >>= 1) {
      i += (i + step <= len && docs[i + step - 1] < next) ? step : 0;
    }
    if constexpr (requires { excludes.Drop(docs, scores, len); }) {
      return i + excludes.Drop(docs + i, scores + i, len - i);
    } else if constexpr (requires { excludes.Words(); }) {
      return ExcludeWords(excludes, docs, scores, i, len);
    } else {
      uint32_t kept = i;
      for (; i != len; ++i) {
        const auto doc = docs[i];
        docs[kept] = doc;
        scores[kept] = scores[i];
        kept += static_cast<uint32_t>(!IsExcluded(excludes, doc));
      }
      return kept;
    }
  }
}

template<typename Excludes>
IRS_FORCE_INLINE uint32_t DropExcluded(Excludes& excludes, const doc_id_t* in,
                                       uint32_t n, doc_id_t* out) {
  if constexpr (std::is_same_v<Excludes, utils::Empty>) {
    if (in != out) {
      std::copy_n(in, n, out);
    }
    return n;
  } else if constexpr (requires { excludes.Drop(in, n, out); }) {
    return excludes.Drop(in, n, out);
  } else {
    uint32_t kept = 0;
    for (uint32_t i = 0; i != n; ++i) {
      const auto doc = in[i];
      out[kept] = doc;
      kept += static_cast<uint32_t>(!IsExcluded(excludes, doc));
    }
    return kept;
  }
}

template<typename Excludes>
IRS_FORCE_INLINE uint32_t CountExcluded(Excludes& excludes,
                                        const doc_id_t* docs, uint32_t len) {
  if constexpr (requires { excludes.CountMasked(docs, len); }) {
    return excludes.CountMasked(docs, len);
  }
  uint32_t excluded = 0;
  for (uint32_t i = 0; i != len; ++i) {
    excluded += static_cast<uint32_t>(IsExcluded(excludes, docs[i]));
  }
  return excluded;
}

}  // namespace irs::detail
