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

#include "iresearch/search/detail/window.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::fill {

class SingleDocs {
 public:
  explicit SingleDocs(doc_id_t doc) noexcept : _doc{doc} {}

  doc_id_t FillOr(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask) {
    return FillOrImpl(min, max, mask, [](uint32_t) noexcept {});
  }

  template<ScoreMergeType M>
  doc_id_t FillMerge(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask,
                     score_t* IRS_RESTRICT scores, score_t constant) {
    return FillOrImpl(min, max, mask, [=](uint32_t offset) IRS_FORCE_INLINE {
      Merge<M>(scores[offset], constant);
    });
  }

  doc_id_t FillAndNot(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask) {
    if (_doc >= max) {
      return _doc;
    }
    if (_doc >= min) {
      const auto offset = static_cast<uint32_t>(_doc - min);
      UnsetBit(mask[offset / detail::kWindowBits],
               offset % detail::kWindowBits);
    }
    return _doc = doc_limits::kEOF;
  }

 private:
  template<typename Write>
  doc_id_t FillOrImpl(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask,
                      Write&& write) {
    if (_doc >= max) {
      return _doc;
    }
    if (_doc >= min) {
      const auto offset = static_cast<uint32_t>(_doc - min);
      SetBit(mask[offset / detail::kWindowBits], offset % detail::kWindowBits);
      write(offset);
    }
    return _doc = doc_limits::kEOF;
  }

  doc_id_t _doc;
};

}  // namespace irs::fill
