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

#include <utility>

#include "iresearch/search/detail/masked_leaf.hpp"
#include "iresearch/search/detail/window.hpp"
#include "iresearch/search/top/pruned_leaf.hpp"

namespace irs::top {

template<typename InputType>
class PostingPrunedClause : public PrunedProbeBase<InputType> {
  using Base = PrunedProbeBase<InputType>;

  using Base::_base;
  using Base::_doc;
  using Base::_docs;
  using Base::_freqs;
  using Base::_last;
  using Base::_lazy;
  using Base::_leaf;
  using Base::_left_in_list;
  using Base::_needs_reposition;
  using Base::_provider;
  using Base::_walk;
  using Base::DecodeLazyFreqs;
  using Base::Matches;
  using Base::ReadFill;
  using Base::Tests;

 public:
  using Base::AdvanceBlock;
  using Base::MaxScore;
  using Base::Value;

  PostingPrunedClause() = default;

  void Prepare(const PostingMeta& meta, const duckdb::InputFile* doc_in,
               IndexFeatures layout, const SegmentView& segment,
               const TermReader& field, const detail::ScoreArgs& args) {
    _lazy = nullptr;
    if (Base::PrepareCommon(meta, doc_in, layout, segment, field, args)) {
      _leaf.Inline(meta.docs_count, detail::InlineKindOf(meta));
      _doc = meta.first;
    } else {
      _leaf.Inline(1, block_io::FillLeaf::Kind::DocsTail);
    }
  }

  PostingPrunedClause(const PostingMeta& meta, const duckdb::InputFile* doc_in,
                      IndexFeatures layout, const SegmentView& segment,
                      const TermReader& field, const detail::ScoreArgs& args) {
    Prepare(meta, doc_in, layout, segment, field, args);
  }

  ScoreFunction PrepareScore() {
    const auto& recipe = _provider.recipe;
    SDB_ASSERT(recipe.segment != nullptr && recipe.field != nullptr);
    _provider.freq.value = _gather;
    auto own = PrepareFieldScore(recipe.args, *recipe.segment,
                                 recipe.field->meta(), _provider);
    _norms = own.norms;
    return std::move(own.score);
  }

  NormColumn* Norms() const noexcept { return _norms; }

  IRS_FORCE_INLINE void FetchScoreArgs(uint32_t slot) noexcept {
    SDB_ASSERT(slot < kScoreBlock);
    _gather[slot] = Freq();
  }

  IRS_FORCE_INLINE ScoreMask Hits(const doc_id_t* docs, uint32_t n,
                                  uint32_t* IRS_RESTRICT freqs) {
    SDB_ASSERT(n != 0 && n <= kScoreBlock);
    const auto last = docs[n - 1];
    if (last < _doc) {
      return 0;
    }
    const uint32_t spread = last - docs[0];
    const uint32_t span = this->LeafSpan();
    if (n > 2 && uint64_t{spread} * _leaf.Len() <
                   uint64_t{n - 2} * irs::detail::kProbeSteps * span) {
      return Merge(docs, n, freqs);
    }
    ScoreMask hits = 0;
    for (uint32_t j = 0; j != n; ++j) {
      const bool hit = Probe(docs[j]) == docs[j];
      hits |= static_cast<ScoreMask>(hit) << j;
      DecodeLazyFreqs(hit);
      freqs[j] = _freqs.data[_leaf.Index()];
    }
    return hits;
  }

  void ScoreWith(const ScoreFunction& score, const doc_id_t* docs,
                 uint32_t* freqs, score_t* scores, uint32_t n) {
    if (_norms) {
      _norms->Fetch(docs, static_cast<scores_size_t>(n));
    }
    _provider.freq.value = freqs;
    score.Score(scores, static_cast<scores_size_t>(n));
    _provider.freq.value = _gather;
  }

  uint32_t Keep(doc_id_t* IRS_RESTRICT docs, score_t* IRS_RESTRICT scores,
                uint32_t n) {
    uint32_t kept = 0;
    Tests(docs, n,
          [&](uint32_t i, doc_id_t doc, bool hit, uint32_t freq)
            IRS_FORCE_INLINE {
              docs[kept] = doc;
              scores[kept] = scores[i];
              _gather[kept] = freq;
              kept += static_cast<uint32_t>(hit);
            });
    return kept;
  }

  IRS_FORCE_INLINE doc_id_t Probe(doc_id_t target) {
    if (target <= _doc) [[unlikely]] {
      return _doc;
    }
    if (target <= _last) [[likely]] {
      return _doc = _leaf.Find(std::begin(_docs), _base, target);
    }
    return ProbeSlow(target);
  }

 private:
  IRS_FORCE_INLINE uint32_t Freq() noexcept {
    DecodeLazyFreqs();
    return _freqs.data[_leaf.Index()];
  }

  IRS_NO_INLINE ScoreMask Merge(const doc_id_t* docs, uint32_t n,
                                uint32_t* IRS_RESTRICT freqs) {
    doc_id_t targets[kScoreBlock];
    std::fill(std::copy_n(docs, n, targets), std::end(targets),
              doc_limits::kEOF);
    ScoreMask hits = 0;
    Matches(targets, n, [&](uint32_t i, uint32_t freq) IRS_FORCE_INLINE {
      freqs[i] = freq;
      hits |= ScoreMask{1} << i;
    });
    return hits;
  }

  IRS_NO_INLINE doc_id_t ProbeSlow(doc_id_t target) {
    if (!_needs_reposition) [[likely]] {
      if (const auto span = this->LeafSpan();
          target - span <= _last || target <= _walk.UpperBound()) [[likely]] {
        if (_left_in_list == 0) [[unlikely]] {
          return _doc = doc_limits::kEOF;
        }
        ReadFill(_last);
        if (target <= _last) [[likely]] {
          return _doc = _leaf.Find(std::begin(_docs), _base, target);
        }
      }
    }
    AdvanceBlock(target);
    if (_needs_reposition) {
      if (_left_in_list == 0) [[unlikely]] {
        return _doc = doc_limits::kEOF;
      }
      Base::Reposition();
      ReadFill(_doc, true);
    }
    while (_last < target) {
      if (_left_in_list == 0) [[unlikely]] {
        return _doc = doc_limits::kEOF;
      }
      ReadFill(_last);
    }
    return _doc = _leaf.Find(std::begin(_docs), _base, target);
  }

  NormColumn* _norms = nullptr;
  ABSL_CACHELINE_ALIGNED uint32_t _gather[kScoreBlock]{};
};

extern template class PostingPrunedClause<duckdb::MemoryReader>;
extern template class PostingPrunedClause<duckdb::InputFileReader>;

}  // namespace irs::top
