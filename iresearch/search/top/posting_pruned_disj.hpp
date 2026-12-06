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

#include "iresearch/search/detail/posting_leaf.hpp"
#include "iresearch/search/detail/score_filter.hpp"
#include "iresearch/search/top/pruned_leaf.hpp"

namespace irs::top {

template<typename InputType>
class PostingPrunedDisj : public PrunedProbeBase<InputType> {
  using Base = PrunedProbeBase<InputType>;

  using Base::_base;
  using Base::_doc;
  using Base::_docs;
  using Base::_freqs;
  using Base::_last;
  using Base::_lazy;
  using Base::_leaf;
  using Base::_left_in_leaf;
  using Base::_left_in_list;
  using Base::_len;
  using Base::_needs_reposition;
  using Base::_provider;
  using Base::_score;
  using Base::_scored;
  using Base::DecodeLazyFreqs;
  using Base::FirstNotBelow;
  using Base::Members;
  using Base::ReadLeaf;
  using Base::RepositionForWindow;
  using Base::ScoreLeaf;
  using Base::Scores;

 public:
  using Base::AdvanceBlock;
  using Base::MaxScore;
  using Base::Value;

  PostingPrunedDisj() = default;

  void Prepare(const PostingMeta& meta, const duckdb::InputFile* doc_in,
               IndexFeatures layout, const SegmentView& segment,
               const TermReader& field, const detail::ScoreArgs& args) {
    _masked = false;
    if (Base::PrepareCommon(meta, doc_in, layout, segment, field, args)) {
      _left_in_leaf = meta.docs_count - 1;
      _doc = meta.first;
    }
  }

  PostingPrunedDisj(const PostingMeta& meta, const duckdb::InputFile* doc_in,
                    IndexFeatures layout, const SegmentView& segment,
                    const TermReader& field, const detail::ScoreArgs& args) {
    Prepare(meta, doc_in, layout, segment, field, args);
  }

  doc_id_t Seek(doc_id_t target) {
    if (target <= _doc) [[unlikely]] {
      return _doc;
    }
    Unmask(target);
    AdvanceBlock(target);
    if (_left_in_leaf == 0) [[unlikely]] {
      if (_left_in_list == 0) [[unlikely]] {
        return _doc = doc_limits::kEOF;
      }
      Base::Reposition();
      ReadLeaf(_doc);
    }
    for (;;) {
      if (_left_in_leaf != 0 && target <= _last) {
        return _doc = TakeFrom(target);
      }
      _left_in_leaf = 0;
      if (_left_in_list == 0) [[unlikely]] {
        return _doc = doc_limits::kEOF;
      }
      ReadLeaf(*(std::end(_docs) - 1));
    }
  }

  template<typename Visitor>
  IRS_FORCE_INLINE void ForEachScoredBlock(doc_id_t max, Visitor&& visit) {
    if (_doc >= max) [[unlikely]] {
      return;
    }
    Unmask(_doc);
    Base::ForEachScoredBlock(max, std::forward<Visitor>(visit));
  }

  void Fill(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask,
            score_t* IRS_RESTRICT window) {
    if (_doc >= max) {
      return;
    }
    Unmask(_doc);
    RepositionForWindow(_doc);
    const auto* const end = std::cend(_docs);
    const auto* begin = end - _left_in_leaf - 1;
    for (;;) {
      if (!_scored) {
        ScoreLeaf();
      }
      const auto* const scores = Scores() + (begin - std::cbegin(_docs));
      if (_last >= max) {
        const auto* const it = detail::AddUntil<ScoreMergeType::Sum, false>(
          begin, end, scores, min, max, nullptr, mask, window);
        _left_in_leaf = static_cast<uint32_t>(end - it) - 1;
        _doc = *it;
        return;
      }
      if (end - begin != doc_limits::kBlockSize ||
          !detail::AddBits<ScoreMergeType::Sum>(begin, scores, min, _score.bits,
                                                mask, window)) {
        detail::AddWhole<ScoreMergeType::Sum, false>(begin, end, scores, min,
                                                     nullptr, mask, window);
      }
      if (_left_in_list == 0) {
        _left_in_leaf = 0;
        _doc = doc_limits::kEOF;
        return;
      }
      ReadLeaf(_last);
      begin = end - _len;
    }
  }

  template<typename DocsBuffer, typename ScoresBuffer>
  void ScoreCandidates(DocsBuffer& cand_docs, ScoresBuffer& cand_scores,
                       bool required) {
    const auto count = static_cast<uint32_t>(cand_docs.size());
    SDB_ASSERT(count != 0);
    if (_doc > cand_docs[count - 1]) {
      if (required) {
        cand_docs.resize(0);
        cand_scores.resize(0);
      }
      return;
    }
    Mask();
    ABSL_CACHELINE_ALIGNED doc_id_t docs[kScoreBlock];
    ABSL_CACHELINE_ALIGNED uint32_t slots[kScoreBlock];
    ABSL_CACHELINE_ALIGNED uint32_t freqs[kScoreBlock];
    ABSL_CACHELINE_ALIGNED score_t scores[kScoreBlock];
    _provider.freq.value = freqs;
    uint32_t out = 0;
    uint32_t hits = 0;
    const auto merge = [&] {
      detail::MergeHits(required, docs, slots, scores, hits, cand_docs,
                        cand_scores, out);
      hits = 0;
    };
    for (uint32_t begin = 0; begin < count && !doc_limits::eof(_doc);
         begin += kScoreBlock) {
      const auto n = std::min<uint32_t>(count - begin, kScoreBlock);
      const auto* const chunk = &cand_docs[begin];
      Members(chunk, n,
              [&](uint32_t i, doc_id_t doc, bool hit, uint32_t freq)
                IRS_FORCE_INLINE {
                  if (hit) {
                    docs[hits] = doc;
                    slots[hits] = begin + i;
                    freqs[hits] = freq;
                    if (++hits == kScoreBlock) {
                      FetchAndScoreBlock(*_score.fetcher, _score.score, docs,
                                         scores);
                      merge();
                    }
                  }
                });
    }
    if (hits != 0) {
      FetchAndScore(*_score.fetcher, _score.score, docs, scores, hits);
      merge();
    }
    _provider.freq.value = _freqs.data;
    if (required) {
      cand_docs.resize(out);
      cand_scores.resize(out);
    }
  }

 private:
  void Mask() noexcept {
    if (_masked) {
      return;
    }
    _masked = true;
    _masked_max = _needs_reposition ? doc_limits::kInvalid : _last;
    _lazy = nullptr;
    _leaf.Reset({.bitset = nullptr,
                 .words = 0,
                 .max = _last,
                 .kind = block_io::DocsKind(_len)},
                nullptr, _len);
  }

  void Unmask(doc_id_t target) {
    if (!_masked) [[likely]] {
      return;
    }
    _masked = false;
    if (_needs_reposition) {
      return;
    }
    if (target > _last) {
      _lazy = nullptr;
      _left_in_leaf = 0;
      _doc = _last;
      return;
    }
    const auto len = _leaf.Len();
    if (_last != _masked_max) {
      _leaf.template Materialize<!InputType::CONTIGUOUS>(_base,
                                                         std::end(_docs) - len);
      DecodeLazyFreqs();
      _len = len;
      _scored = false;
      if constexpr (InputType::CONTIGUOUS) {
        _score.bits = _leaf.Bits(_base);
      } else {
        _score.bits = {};
      }
    }
    const auto* const it = FirstNotBelow(std::end(_docs) - len, _doc);
    _left_in_leaf = static_cast<uint32_t>(std::end(_docs) - it) - 1;
  }

  IRS_FORCE_INLINE doc_id_t TakeFrom(doc_id_t target) noexcept {
    const auto* const it =
      FirstNotBelow(std::end(_docs) - _left_in_leaf, target);
    _left_in_leaf = static_cast<uint32_t>(std::end(_docs) - it) - 1;
    return *it;
  }

  doc_id_t _masked_max = doc_limits::kInvalid;
  bool _masked = false;
};

}  // namespace irs::top
