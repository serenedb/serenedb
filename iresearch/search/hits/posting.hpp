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
#include <span>
#include <tuple>
#include <type_traits>
#include <utility>

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/bitset/exclude_block.hpp"
#include "iresearch/search/hits/root.hpp"
#include "iresearch/search/lead/posting_scored.hpp"
#include "iresearch/search/leaf/posting_batch.hpp"
#include "iresearch/search/scorers/column_collector.hpp"
#include "iresearch/search/scorers/score_args.hpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/meta/empty.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::hits {

template<typename InputType>
class BoostTerm {
 public:
  explicit BoostTerm(ColumnArgsFetcher& fetcher) noexcept : _fetcher{fetcher} {}

  BoostTerm(BoostTerm&&) = delete;
  BoostTerm& operator=(BoostTerm&&) = delete;

  void Prepare(const PostingMeta& meta, const duckdb::InputFile* doc_in,
               const SegmentView& segment, const TermReader& field,
               const irs::detail::ScoreArgs& args) {
    _leaf.Prepare(meta, doc_in, segment, field, args);
    _score = _leaf.PrepareScore();
    _doc = doc_limits::kInvalid;
  }

  void Apply(const doc_id_t* IRS_RESTRICT docs, score_t* IRS_RESTRICT scores,
             uint32_t len) {
    const doc_id_t last = docs[len - 1];
    auto doc = _doc;
    if (doc > last) {
      return;
    }
    uint32_t at = 0;
    uint32_t held = 0;
    for (;;) {
      if (doc < docs[at]) {
        doc = _leaf.Seek(docs[at]);
        if (doc > last) {
          break;
        }
      }
      at = static_cast<uint32_t>(LeafLowerBound<doc_limits::kBlockSize>(
                                   docs, docs + len, docs + at, doc) -
                                 docs);
      if (docs[at] != doc) {
        continue;
      }
      _cand[held] = doc;
      _pos[held] = at;
      _leaf.FetchScoreArgs(held);
      if (++held == kScoreBlock) {
        Flush(scores, held);
        held = 0;
      }
      doc = _leaf.Next();
      if (doc > last) {
        break;
      }
      ++at;
    }
    _doc = doc;
    if (held != 0) {
      Flush(scores, held);
    }
  }

 private:
  void Flush(score_t* IRS_RESTRICT scores, uint32_t held) {
    std::fill(_cand + held, _cand + kScoreBlock, _cand[held - 1]);
    FetchAndScoreBlock(_fetcher, _score, _cand, _boosts);
    for (uint32_t i = 0; i != held; ++i) {
      scores[_pos[i]] += _boosts[i];
    }
  }

  ColumnArgsFetcher& _fetcher;
  irs::detail::PostingLeadScored<InputType> _leaf;
  doc_id_t _doc = doc_limits::kInvalid;
  ScoreFunction _score;
  ABSL_CACHELINE_ALIGNED doc_id_t _cand[kScoreBlock];
  ABSL_CACHELINE_ALIGNED score_t _boosts[kScoreBlock];
  uint32_t _pos[kScoreBlock];
};

template<typename InputType, typename Boost, typename Excludes>
class Posting : public Root, public irs::detail::PostingBatch<InputType, true> {
  using Base = irs::detail::PostingBatch<InputType, true>;

  using Base::_last;
  using Base::_left_in_list;
  using Base::kBlock;
  using Base::ReadDocs;
  using Base::ScoreBlock;
  using Base::ScoreTail;

 public:
  static constexpr bool kBoost = !std::is_same_v<Boost, utils::Empty>;
  static constexpr bool kExcludes = !std::is_same_v<Excludes, utils::Empty>;

  template<typename BoostArgs, typename ExcludesArgs>
  Posting(std::piecewise_construct_t, BoostArgs&& boost,
          ExcludesArgs&& excludes)
    : _boost{std::make_from_tuple<Boost>(std::forward<BoostArgs>(boost))},
      _excludes{
        std::make_from_tuple<Excludes>(std::forward<ExcludesArgs>(excludes))} {}

  Posting(Posting&&) = delete;
  Posting& operator=(Posting&&) = delete;

  void Prepare(const PostingMeta& meta, const duckdb::InputFile* doc_in,
               const SegmentView& segment, const TermReader& field,
               const irs::detail::ScoreArgs& args, IndexFeatures layout,
               bool bounds) {
    SDB_ASSERT(!IsInline(meta));
    this->OpenList(meta, doc_in, layout, bounds);
    this->MakeScore(segment, field, args);
  }

  Boost& Optional() noexcept { return _boost; }

  uint32_t Run(doc_id_t min, doc_id_t max, doc_id_t* IRS_RESTRICT docs,
               score_t* IRS_RESTRICT scores) final {
    const uint32_t emitted = Drain(docs, scores, min, max);
    if (_at != _len) {
      return emitted;
    }
    return Refill(docs, scores, emitted, min, max);
  }

 private:
  IRS_NO_INLINE uint32_t Refill(doc_id_t* IRS_RESTRICT docs,
                                score_t* IRS_RESTRICT scores, uint32_t emitted,
                                doc_id_t min, doc_id_t max) {
    if (!this->Start(min)) {
      return emitted;
    }
    const auto capacity = static_cast<uint32_t>(max - min);
    while (_left_in_list != 0) {
      const auto len = std::min(_left_in_list, kBlock);
      if (emitted + kBlock > capacity) [[unlikely]] {
        _at = 0;
        _len = Fill(_block.data(), _scores.data(), len);
        emitted += Drain(docs + emitted, scores + emitted, min, max);
        if (_at != _len) {
          break;
        }
        continue;
      }
      auto* const dest = docs + emitted;
      auto* const out = scores + emitted;
      auto kept = Fill(dest, out, len);
      if (kept != 0 && dest[0] < min) [[unlikely]] {
        kept = DropBelow(dest, out, kept, min);
      }
      if (kept == 0 || dest[kept - 1] < max) [[likely]] {
        emitted += kept;
        continue;
      }
      const auto stop = static_cast<uint32_t>(
        LeafLowerBound<kBlock>(dest, dest + kept, max) - dest);
      _len = kept - stop;
      _at = 0;
      std::copy_n(dest + stop, _len, _block.data());
      std::copy_n(out + stop, _len, _scores.data());
      return emitted + stop;
    }
    return emitted;
  }

  IRS_NO_INLINE static uint32_t DropBelow(doc_id_t* IRS_RESTRICT docs,
                                          score_t* IRS_RESTRICT scores,
                                          uint32_t len, doc_id_t min) noexcept {
    const auto below = static_cast<uint32_t>(
      LeafLowerBound<kBlock>(docs, docs + len, min) - docs);
    len -= below;
    std::copy_n(docs + below, len, docs);
    std::copy_n(scores + below, len, scores);
    return len;
  }

  IRS_FORCE_INLINE uint32_t Fill(doc_id_t* IRS_RESTRICT dest,
                                 score_t* IRS_RESTRICT out, uint32_t len) {
    const auto bits = ReadDocs(dest, len);
    if (len == kBlock) {
      ScoreBlock(dest, out, bits);
    } else {
      ScoreTail(dest, out, len);
    }
    if constexpr (kBoost) {
      _boost.Apply(dest, out, len);
    }
    if constexpr (kExcludes) {
      len = irs::detail::ExcludeBlock(_excludes, dest, out, len);
    }
    return len;
  }

  IRS_FORCE_INLINE uint32_t Drain(doc_id_t* IRS_RESTRICT docs,
                                  score_t* IRS_RESTRICT scores, doc_id_t min,
                                  doc_id_t max) noexcept {
    if (_at == _len) {
      return 0;
    }
    const doc_id_t* const begin = _block.data();
    const auto* first = begin + _at;
    const auto* last = begin + _len;
    if (*first < min) [[unlikely]] {
      first = ScanNotBelow(first, last, min);
      if (first == last) [[unlikely]] {
        _at = _len;
        return 0;
      }
      _at = static_cast<uint32_t>(first - begin);
    }
    if (*first >= max) [[unlikely]] {
      return 0;
    }
    const auto* const src = _scores.data() + _at;
    if (last[-1] >= max) [[unlikely]] {
      const auto n =
        irs::detail::CopyBelow(first, last, max, docs, src, scores);
      _at += n;
      return n;
    }
    const auto n = static_cast<uint32_t>(last - first);
    std::copy_n(first, n, docs);
    std::copy_n(src, n, scores);
    _at = _len;
    return n;
  }

  DocsBuf _block;
  SlackBuf<score_t, doc_limits::kBlockSize, doc_limits::kScoresSlack> _scores;
  uint32_t _len = 0;
  uint32_t _at = 0;
  [[no_unique_address]] Boost _boost;
  [[no_unique_address]] Excludes _excludes;
};

}  // namespace irs::hits
