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

#include <roaring/bitset_util.h>

#include <algorithm>

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/search/detail/window.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::fill {

class InlineDocs {
 public:
  explicit InlineDocs(const PostingMeta& meta) noexcept
    : _span{InlineSpan::Of(meta)}, _doc{meta.first} {
    SDB_ASSERT(IsInline(meta));
  }

  doc_id_t FillOr(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask) {
    return Walk(
      min, max,
      [&](uint32_t offset) IRS_FORCE_INLINE {
        SetBit(mask[offset / detail::kWindowBits],
               offset % detail::kWindowBits);
      },
      [&](uint32_t lo, uint32_t hi) IRS_FORCE_INLINE {
        roaring::internal::bitset_set_range(mask, lo, hi);
      });
  }

  template<ScoreMergeType M>
  doc_id_t FillMerge(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask,
                     score_t* IRS_RESTRICT scores, score_t constant) {
    const auto add = [&](uint32_t offset) IRS_FORCE_INLINE {
      SetBit(mask[offset / detail::kWindowBits], offset % detail::kWindowBits);
      Merge<M>(scores[offset], constant);
    };
    return Walk(min, max, add, [&](uint32_t lo, uint32_t hi) IRS_FORCE_INLINE {
      roaring::internal::bitset_set_range(mask, lo, hi);
      for (auto offset = lo; offset != hi; ++offset) {
        Merge<M>(scores[offset], constant);
      }
    });
  }

  doc_id_t FillAndNot(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask) {
    return Walk(
      min, max,
      [&](uint32_t offset) IRS_FORCE_INLINE {
        UnsetBit(mask[offset / detail::kWindowBits],
                 offset % detail::kWindowBits);
      },
      [&](uint32_t lo, uint32_t hi) IRS_FORCE_INLINE {
        roaring::internal::bitset_reset_range(mask, lo, hi);
      });
  }

 private:
  template<typename Bit, typename Range>
  IRS_FORCE_INLINE doc_id_t Walk(doc_id_t min, doc_id_t max, Bit&& bit,
                                 Range&& range) {
    if (_doc >= max) {
      return _doc;
    }
    const auto from = std::max(min, _doc);
    if (_span.pair) {
      for (auto doc = _span.Seek(from); doc < max; doc = _span.Seek(doc + 1)) {
        bit(static_cast<uint32_t>(doc - min));
      }
    } else if (const auto hi = std::min(max, _span.last + 1); from + 1 == hi) {
      bit(static_cast<uint32_t>(from - min));
    } else if (from < hi) {
      range(static_cast<uint32_t>(from - min), static_cast<uint32_t>(hi - min));
    }
    return _doc = _span.Seek(max);
  }

  InlineSpan _span;
  doc_id_t _doc;
};

}  // namespace irs::fill
