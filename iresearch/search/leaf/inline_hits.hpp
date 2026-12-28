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

#include <cstdint>

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/scorers/all_docs_score.hpp"
#include "iresearch/search/scorers/score_args.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::detail {

class InlineHits {
 public:
  InlineHits(const PostingMeta& meta, const SegmentView& segment,
             const TermReader& field, const ScoreArgs& args) {
    SDB_ASSERT(IsInline(meta));
    _len = InlineScores(segment, field, meta, args, _docs.data(), _scores);
  }

  template<typename Emit>
  IRS_FORCE_INLINE uint32_t Take(doc_id_t min, doc_id_t max, Emit&& emit) {
    const auto* const docs = _docs.data();
    auto at = _at;
    while (at != _len && docs[at] < min) {
      ++at;
    }
    auto end = at;
    while (end != _len && docs[end] < max) {
      ++end;
    }
    _at = end;
    const auto n = end - at;
    if (n != 0) {
      emit(docs + at, _scores + at, n);
    }
    return n;
  }

 private:
  DocsBuf _docs;
  score_t _scores[doc_limits::kBlockSize];
  uint32_t _len = 0;
  uint32_t _at = 0;
};

}  // namespace irs::detail
