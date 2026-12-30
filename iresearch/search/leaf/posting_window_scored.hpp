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
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/leaf/posting_leaf.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::detail {

template<typename InputType, ScoreMergeType MergeType, bool Counts>
class PostingWindowScored : public PostingLeaf<InputType, kWindowScoredShape> {
  static_assert(
    MergeType != ScoreMergeType::Noop,
    "a clause of a disjunction is merged into what the others said");

  using Base = PostingLeaf<InputType, kWindowScoredShape>;

  using Base::_doc;
  using Base::_docs;
  using Base::_last;
  using Base::_left_in_leaf;
  using Base::_left_in_list;
  using Base::_score;
  using Base::kBlock;
  using Base::ReadLeafBelow;
  using Base::ScoresAt;

  static constexpr bool kCounts = Counts;

 public:
  PostingWindowScored() = default;

  PostingWindowScored(const PostingMeta& meta, const duckdb::InputFile* doc_in,
                      bool has_score_bounds, const SegmentView& segment,
                      const TermReader& field, const ScoreArgs& args) {
    Prepare(meta, doc_in, has_score_bounds, segment, field, args);
  }

  void Prepare(const PostingMeta& meta, const duckdb::InputFile* doc_in,
               bool has_score_bounds, const SegmentView& segment,
               const TermReader& field, const ScoreArgs& args);

  doc_id_t Count(doc_id_t min, doc_id_t max, uint32_t* IRS_RESTRICT counts,
                 uint64_t* IRS_RESTRICT mask, score_t* IRS_RESTRICT window)
    requires Counts;

  doc_id_t Fill(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask,
                score_t* IRS_RESTRICT window)
    requires(!Counts);

  doc_id_t AddMasked(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask,
                     score_t* IRS_RESTRICT window)
    requires(!Counts);

 private:
  IRS_FORCE_INLINE doc_id_t Add(doc_id_t min, doc_id_t max,
                                uint32_t* IRS_RESTRICT counts,
                                uint64_t* IRS_RESTRICT mask,
                                score_t* IRS_RESTRICT window) {
    return WalkLeaves<true>(
      min, max,
      [&](const doc_id_t* begin, const doc_id_t* end, bool whole)
        IRS_FORCE_INLINE -> const doc_id_t* {
          if (whole) {
            if constexpr (!kCounts) {
              if (end - begin == kBlock &&
                  AddBits<MergeType>(begin, ScoresAt(begin), min, _score.bits,
                                     mask, window)) {
                return end;
              }
            }
            AddWhole<MergeType, kCounts>(begin, end, ScoresAt(begin), min,
                                         counts, mask, window);
            return end;
          }
          return AddUntil<MergeType, kCounts>(begin, end, ScoresAt(begin), min,
                                              max, counts, mask, window);
        });
  }

  template<bool Score, typename Range>
  IRS_FORCE_INLINE doc_id_t WalkLeaves(doc_id_t min, doc_id_t max,
                                       Range&& range) {
    SDB_ASSERT(min < max);
    if (!this->Start(min, max)) {
      return _doc;
    }
    const auto* const end = std::cend(_docs);
    if (_left_in_leaf != 0) {
      const auto* const begin = ScanNotBelow(end - _left_in_leaf, end, min);
      const auto* const it =
        begin == end ? end : range(begin, end, _last < max);
      _left_in_leaf = static_cast<uint32_t>(end - it);
      if (it != end) {
        return _doc = *it;
      }
    }
    for (;;) {
      if (_left_in_list == 0) {
        return _doc = doc_limits::kEOF;
      }
      const auto len = std::min(_left_in_list, kBlock);
      _left_in_list -= len;
      if (!this->template ReadLeafBelow<Score>(len, min)) {
        continue;
      }
      const auto* const it =
        range(ScanNotBelow(end - len, end, min), end, _last < max);
      if (it != end) {
        _left_in_leaf = static_cast<uint32_t>(end - it);
        return _doc = *it;
      }
    }
  }
};

template<typename InputType, ScoreMergeType MergeType, bool Counts>
void PostingWindowScored<InputType, MergeType, Counts>::Prepare(
  const PostingMeta& meta, const duckdb::InputFile* doc_in,
  bool has_score_bounds, const SegmentView& segment, const TermReader& field,
  const ScoreArgs& args) {
  this->MakeScore(segment, field, args);
  if (!this->OpenList(meta, doc_in, field.meta().index_features,
                      has_score_bounds)) {
    _doc = this->SetInline(meta);
    this->ScoreLeaf(kBlock - meta.docs_count, meta.docs_count);
  }
}

template<typename InputType, ScoreMergeType MergeType, bool Counts>
doc_id_t PostingWindowScored<InputType, MergeType, Counts>::Count(
  doc_id_t min, doc_id_t max, uint32_t* IRS_RESTRICT counts,
  uint64_t* IRS_RESTRICT mask, score_t* IRS_RESTRICT window)
  requires Counts
{
  return Add(min, max, counts, mask, window);
}

template<typename InputType, ScoreMergeType MergeType, bool Counts>
doc_id_t PostingWindowScored<InputType, MergeType, Counts>::Fill(
  doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask,
  score_t* IRS_RESTRICT window)
  requires(!Counts)
{
  return Add(min, max, nullptr, mask, window);
}

template<typename InputType, ScoreMergeType MergeType, bool Counts>
doc_id_t PostingWindowScored<InputType, MergeType, Counts>::AddMasked(
  doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask,
  score_t* IRS_RESTRICT window)
  requires(!Counts)
{
  return WalkLeaves<false>(min, max,
                           [&](const doc_id_t* begin, const doc_id_t* end, bool)
                             IRS_FORCE_INLINE {
                               return this->template ScoreMasked<MergeType>(
                                 begin, end, min, max, mask, window);
                             });
}

extern template class PostingWindowScored<duckdb::MemoryReader,
                                          ScoreMergeType::Sum, true>;
extern template class PostingWindowScored<duckdb::MemoryReader,
                                          ScoreMergeType::Sum, false>;
extern template class PostingWindowScored<duckdb::MemoryReader,
                                          ScoreMergeType::Max, true>;
extern template class PostingWindowScored<duckdb::MemoryReader,
                                          ScoreMergeType::Max, false>;
extern template class PostingWindowScored<duckdb::InputFileReader,
                                          ScoreMergeType::Sum, true>;
extern template class PostingWindowScored<duckdb::InputFileReader,
                                          ScoreMergeType::Sum, false>;
extern template class PostingWindowScored<duckdb::InputFileReader,
                                          ScoreMergeType::Max, true>;
extern template class PostingWindowScored<duckdb::InputFileReader,
                                          ScoreMergeType::Max, false>;

template<typename InputType, ScoreMergeType MergeType>
using PostingCountScored = PostingWindowScored<InputType, MergeType, true>;

template<typename InputType, ScoreMergeType MergeType>
using PostingFillScored = PostingWindowScored<InputType, MergeType, false>;

}  // namespace irs::detail
