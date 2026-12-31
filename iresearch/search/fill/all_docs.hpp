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

#include "iresearch/formats/posting/common.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/bitset/window.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::fill {

class AllDocs {
 public:
  explicit AllDocs(const SegmentView& segment) noexcept
    : _last{static_cast<doc_id_t>(segment.Docs()) - 1} {}

  doc_id_t FillOr(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask) {
    return Apply<false>(min, max, mask, [](uint32_t) noexcept {});
  }

  template<ScoreMergeType M>
  doc_id_t FillMerge(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask,
                     score_t* IRS_RESTRICT scores, score_t constant) {
    return Apply<false>(min, max, mask, [=](uint32_t docs) IRS_FORCE_INLINE {
      for (uint32_t i = 0; i != docs; ++i) {
        Merge<M>(scores[i], constant);
      }
    });
  }

  doc_id_t FillAndNot(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask) {
    return Apply<true>(min, max, mask, [](uint32_t) noexcept {});
  }

 private:
  template<bool kAndNot, typename Write>
  doc_id_t Apply(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask,
                 Write&& write) const {
    const auto end = std::min(max, _last + 1);
    if (min >= end) {
      return doc_limits::kEOF;
    }
    const uint32_t docs = end - min;
    detail::ApplyRange<kAndNot>(mask, 0, docs);
    write(docs);
    return end > _last ? doc_limits::kEOF : end;
  }

  doc_id_t _last;
};

}  // namespace irs::fill
