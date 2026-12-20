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
#include "iresearch/search/scorers/all_docs_score.hpp"
#include "iresearch/search/scorers/score_args.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/search/top/admit.hpp"
#include "iresearch/search/top/root.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::top {

template<typename Table>
class SinglePosting : public Root {
 public:
  explicit SinglePosting(Table table) noexcept : _admit{table} {}

  void Prepare(const PostingMeta& meta, const SegmentView& segment,
               const TermReader& field, const irs::detail::ScoreArgs& args) {
    SDB_ASSERT(meta.docs_count == 1);
    _doc = meta.first;
    _score = irs::detail::SingleDocScore(segment, field, _doc, meta.freq, args);
  }

  void Run(doc_id_t min, doc_id_t max, LoserScoreCollector& collector) final {
    if (!doc_limits::valid(_doc) || _doc < min || _doc >= max) {
      return;
    }
    _admit.Add(collector, _score, _doc);
    _doc = doc_limits::kInvalid;
    _admit.Flush(collector);
  }

 private:
  doc_id_t _doc = doc_limits::kInvalid;
  score_t _score = 0;
  [[no_unique_address]] Admit<Table> _admit;
};

template<typename Table>
class InlinePosting : public Root {
 public:
  explicit InlinePosting(Table table) noexcept : _admit{table} {}

  void Prepare(const PostingMeta& meta, const SegmentView& segment,
               const TermReader& field, const irs::detail::ScoreArgs& args) {
    SDB_ASSERT(IsInline(meta) && meta.docs_count > 1);
    _len = irs::detail::InlineScores(segment, field, meta, args, _docs.data(),
                                     _scores);
    _at = 0;
  }

  void Run(doc_id_t min, doc_id_t max, LoserScoreCollector& collector) final {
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
    if (end != at) {
      _admit.AddDocs(collector, docs + at, end - at, _scores + at);
      _admit.Flush(collector);
    }
  }

 private:
  DocsBuf _docs;
  score_t _scores[doc_limits::kBlockSize];
  uint32_t _len = 0;
  uint32_t _at = 0;
  [[no_unique_address]] Admit<Table> _admit;
};

}  // namespace irs::top
