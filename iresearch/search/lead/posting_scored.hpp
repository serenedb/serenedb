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

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/posting_leaf.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::detail {

template<typename InputType>
class PostingLeadScored : public PostingLeaf<InputType, kCursorScoredShape> {
  using Base = PostingLeaf<InputType, kCursorScoredShape>;

  using Base::_freqs;
  using Base::_gather;
  using Base::_left_in_leaf;
  using Base::kBlock;

 public:
  PostingLeadScored() = default;

  PostingLeadScored(const PostingMeta& meta, const duckdb::InputFile* doc_in,
                    const SegmentView& segment, const TermReader& field,
                    const ScoreArgs& args) {
    Prepare(meta, doc_in, segment, field, args);
  }

  void Prepare(const PostingMeta& meta, const duckdb::InputFile* doc_in,
               const SegmentView& segment, const TermReader& field,
               const ScoreArgs& args);

  FieldScore PrepareFieldScore() { return this->MakeDeferredScore(); }

  ScoreFunction PrepareScore() { return PrepareFieldScore().score; }

  IRS_FORCE_INLINE void FetchScoreArgs(uint32_t slot) noexcept {
    _gather.data[slot] = _freqs.data[kBlock - _left_in_leaf - 1];
  }
};

template<typename InputType>
void PostingLeadScored<InputType>::Prepare(const PostingMeta& meta,
                                           const duckdb::InputFile* doc_in,
                                           const SegmentView& segment,
                                           const TermReader& field,
                                           const ScoreArgs& args) {
  SDB_ASSERT(FeaturesHaveFreq(field.meta().index_features));
  this->SetRecipe(segment, field, args);
  if (!this->OpenList(meta, doc_in, field.meta().index_features,
                      field.HasScoreBounds())) {
    this->SetInline(meta);
  }
}

extern template void PostingLeaf<duckdb::MemoryReader,
                                 kCursorScoredShape>::ReadLeafDelta(doc_id_t);
extern template bool
  PostingLeaf<duckdb::MemoryReader, kCursorScoredShape>::ReadToDelta(doc_id_t);
extern template void PostingLeaf<duckdb::InputFileReader,
                                 kCursorScoredShape>::ReadLeafDelta(doc_id_t);
extern template bool PostingLeaf<duckdb::InputFileReader,
                                 kCursorScoredShape>::ReadToDelta(doc_id_t);
extern template class PostingLeadScored<duckdb::MemoryReader>;
extern template class PostingLeadScored<duckdb::InputFileReader>;

}  // namespace irs::detail
