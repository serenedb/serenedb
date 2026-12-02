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

#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/scored_context.hpp"
#include "iresearch/search/hits/root.hpp"
#include "iresearch/search/scorers/all_docs_score.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::hits {

class SinglePosting : public Root {
 public:
  void Prepare(const PostingMeta& meta, const SegmentView& segment,
               const TermReader& field, const irs::detail::ScoreArgs& args) {
    SDB_ASSERT(meta.docs_count == 1);
    _doc = meta.first;
    _score = irs::detail::SingleDocScore(segment, field, _doc, meta.freq, args);
  }

  uint32_t Run(doc_id_t min, doc_id_t max, doc_id_t* docs,
               score_t* scores) final {
    if (!doc_limits::valid(_doc) || _doc < min || _doc >= max) {
      return 0;
    }
    docs[0] = _doc;
    scores[0] = _score;
    _doc = doc_limits::kInvalid;
    return 1;
  }

 private:
  doc_id_t _doc = doc_limits::kInvalid;
  score_t _score = 0;
};

class InlinePosting : public Root {
 public:
  void Prepare(const PostingMeta& meta, const SegmentView& segment,
               const TermReader& field, const irs::detail::ScoreArgs& args) {
    SDB_ASSERT(IsInline(meta) && meta.docs_count > 1);
    _len = irs::detail::InlineScores(segment, field, meta, args, _docs.data(),
                                     _scores);
    _at = 0;
  }

  uint32_t Run(doc_id_t min, doc_id_t max, doc_id_t* docs,
               score_t* scores) final {
    auto at = _at;
    while (at != _len && _docs[at] < min) {
      ++at;
    }
    uint32_t n = 0;
    for (; at != _len && _docs[at] < max; ++at, ++n) {
      docs[n] = _docs[at];
      scores[n] = _scores[at];
    }
    _at = at;
    return n;
  }

 private:
  DocsBuf _docs;
  score_t _scores[doc_limits::kBlockSize];
  uint32_t _len = 0;
  uint32_t _at = 0;
};

}  // namespace irs::hits
