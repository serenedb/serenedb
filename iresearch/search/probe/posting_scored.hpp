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
#include <bit>
#include <vector>

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/leaf/masked.hpp"
#include "iresearch/search/leaf/posting_leaf.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::detail {

template<typename InputType>
class PostingProbeScored : public PostingLeaf<InputType, kProbeScoredShape> {
  using Base = PostingLeaf<InputType, kProbeScoredShape>;

  using Base::_cursor;
  using Base::_doc;
  using Base::_docs;
  using Base::_freqs;
  using Base::_gather;
  using Base::_last;
  using Base::ReadLeafFill;
  using Base::SeekToLeaf;

 public:
  PostingProbeScored() = default;

  PostingProbeScored(const PostingMeta& meta, const duckdb::InputFile* doc_in,
                     const SegmentView& segment, const TermReader& field,
                     const ScoreArgs& args) {
    Prepare(meta, doc_in, segment, field, args);
  }

  void Prepare(const PostingMeta& meta, const duckdb::InputFile* doc_in,
               const SegmentView& segment, const TermReader& field,
               const ScoreArgs& args);

  ScoreFunction PrepareScore() { return this->MakeDeferredScore(); }

  void CollectScorers(std::vector<ScoreFunction>& out) {
    AppendScorer(out, PrepareScore());
  }

  IRS_FORCE_INLINE void FetchScoreArgs(uint32_t slot) noexcept {
    _gather.data[slot] = _freqs.data[_leaf.Index()];
  }

  IRS_FORCE_INLINE uint32_t Freq() const noexcept {
    return _freqs.data[_leaf.Index()];
  }

  IRS_FORCE_INLINE doc_id_t Probe(doc_id_t target) {
    if (target <= _doc) [[unlikely]] {
      return _doc;
    }

    if (_last < target && !ReadTo(target)) [[unlikely]] {
      return _doc = doc_limits::kEOF;
    }

    return _doc = _leaf.Find(std::begin(_docs), _cursor.base, target);
  }

  IRS_FORCE_INLINE ScoreMask Hits(const doc_id_t* IRS_RESTRICT targets,
                                  uint32_t n) {
    return _doc <= targets[n - 1] ? ReadHits(targets, n) : 0;
  }

 private:
  ScoreMask ReadHits(const doc_id_t* IRS_RESTRICT targets, uint32_t n);

  void ReadLeaf(doc_id_t prev) {
    const auto read = ReadLeafFill(prev);
    _leaf.Reset(read.leaf, read.bitset, read.len);
  }

  bool ReadTo(doc_id_t target);

  MaskedLeaf _leaf;
};

template<typename InputType>
void PostingProbeScored<InputType>::Prepare(const PostingMeta& meta,
                                            const duckdb::InputFile* doc_in,
                                            const SegmentView& segment,
                                            const TermReader& field,
                                            const ScoreArgs& args) {
  SDB_ASSERT(FeaturesHaveFreq(field.meta().index_features));
  this->SetRecipe(segment, field, args);
  if (!this->OpenList(meta, doc_in, field.meta().index_features,
                      field.HasScoreBounds())) {
    this->SetInline(meta);
    _leaf.Inline(meta.docs_count, InlineKindOf(meta));
  }
}

template<typename InputType>
ScoreMask PostingProbeScored<InputType>::ReadHits(
  const doc_id_t* IRS_RESTRICT targets, uint32_t n) {
  SDB_ASSERT(n != 0 && n <= kScoreBlock);
  SDB_ASSERT(std::is_sorted(targets, targets + kScoreBlock));
  ScoreMask hits = 0;
  uint32_t index[kScoreBlock];
  for (auto i = CountLess<kScoreBlock>(targets, _doc); i < n;) {
    if (_last < targets[i] && !ReadTo(targets[i])) [[unlikely]] {
      _doc = doc_limits::kEOF;
      break;
    }
    const auto end = CountLess<kScoreBlock>(targets, _last + 1);
    SDB_ASSERT(i < end && end <= n);
    ScoreMask found = 0;
    _doc = _leaf.template Match<kScoreBlock>(std::begin(_docs), _cursor.base,
                                             targets, i, end, found, index);
    ForEachSetBit(found, [&](uint32_t j) IRS_FORCE_INLINE {
      _gather.data[j] = _freqs.data[index[j]];
    });
    hits |= found;
    i = end;
  }
  return hits;
}

template<typename InputType>
bool PostingProbeScored<InputType>::ReadTo(doc_id_t target) {
  return SeekToLeaf(target,
                    [this](doc_id_t prev) IRS_FORCE_INLINE { ReadLeaf(prev); });
}

extern template class PostingProbeScored<duckdb::MemoryReader>;
extern template class PostingProbeScored<duckdb::InputFileReader>;

}  // namespace irs::detail
