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

#include "iresearch/search/leaf/inline_hits.hpp"
#include "iresearch/search/hits/root.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::hits {

class InlinePosting : public Root {
 public:
  InlinePosting(const PostingMeta& meta, const SegmentView& segment,
                const TermReader& field, const irs::detail::ScoreArgs& args)
    : _hits{meta, segment, field, args} {}

  uint32_t Run(doc_id_t min, doc_id_t max, doc_id_t* docs,
               score_t* scores) final {
    return _hits.Take(
      min, max,
      [&](const doc_id_t* taken, const score_t* taken_scores, uint32_t n) {
        std::copy_n(taken, n, docs);
        std::copy_n(taken_scores, n, scores);
      });
  }

 private:
  irs::detail::InlineHits _hits;
};

}  // namespace irs::hits
