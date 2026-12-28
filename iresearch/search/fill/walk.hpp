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

#include <span>
#include <type_traits>
#include <utility>

#include "iresearch/search/detail/column_collector.hpp"
#include "iresearch/search/detail/erasure.hpp"
#include "iresearch/search/detail/window.hpp"
#include "iresearch/search/fill/impl.hpp"
#include "iresearch/search/lead/concept.hpp"
#include "iresearch/search/lead/constant_scored.hpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::fill {

template<lead::Type Leaf>
class WalkDocs {
 public:
  static_assert(!detail::kIsErased<Leaf>);

  template<typename... Args>
  explicit WalkDocs(Args&&... args) : _leaf{std::forward<Args>(args)...} {}

  doc_id_t FillOr(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask) {
    auto doc = From(min);
    while (doc < max) {
      const uint32_t offset = doc - min;
      SetBit(mask[offset / detail::kWindowBits], offset % detail::kWindowBits);
      doc = _leaf.Next();
    }
    return _doc = doc;
  }

  doc_id_t FillAndNot(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask) {
    auto doc = From(min);
    while (doc < max) {
      const uint32_t offset = doc - min;
      UnsetBit(mask[offset / detail::kWindowBits],
               offset % detail::kWindowBits);
      doc = _leaf.Next();
    }
    return _doc = doc;
  }

 private:
  doc_id_t From(doc_id_t min) {
    SDB_ASSERT(doc_limits::valid(min));
    auto doc = _doc;
    if (doc < min) {
      doc = _leaf.Seek(min);
    }
    return doc;
  }

  Leaf _leaf;
  doc_id_t _doc = doc_limits::kInvalid;
};

struct FetchedScore {
  void Score(const doc_id_t* docs, score_t* scores, scores_size_t n) const {
    FetchAndScore(*fetcher, score, docs, scores, n);
  }

  void ScoreBlock(const doc_id_t* docs, score_t* scores) const {
    FetchAndScoreBlock(*fetcher, score, docs, scores);
  }

  ColumnArgsFetcher* fetcher = nullptr;
  ScoreFunction score;
};

template<typename Leaf>
class WalkScored {
  static constexpr bool kOneField =
    requires(Leaf& leaf) { leaf.PrepareFieldScore(); };

  using Score = std::conditional_t<kOneField, FieldScore, FetchedScore>;

 public:
  static_assert(!detail::kIsErased<Leaf>);

  template<typename... Args>
  explicit WalkScored(ScoreMergeType merge, ColumnArgsFetcher& fetcher,
                      Args&&... args)
    : _leaf{std::forward<Args>(args)...},
      _score{Prepare(_leaf, fetcher)},
      _merge{merge} {}

  WalkScored(WalkScored&&) = delete;
  WalkScored& operator=(WalkScored&&) = delete;

  doc_id_t Fill(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask,
                score_t* IRS_RESTRICT scores) {
    ABSL_CACHELINE_ALIGNED doc_id_t docs[kScoreBlock];
    ABSL_CACHELINE_ALIGNED score_t batch[kScoreBlock];
    auto doc = From(min);
    scores_size_t n = 0;
    while (doc < max) {
      const uint32_t offset = doc - min;
      SetBit(mask[offset / detail::kWindowBits], offset % detail::kWindowBits);
      docs[n] = doc;
      _leaf.FetchScoreArgs(n);
      if (++n == kScoreBlock) {
        _score.ScoreBlock(docs, batch);
        Settle(min, docs, batch, kScoreBlock, scores);
        n = 0;
      }
      doc = _leaf.Next();
    }
    if (n != 0) {
      _score.Score(docs, batch, n);
      Settle(min, docs, batch, n, scores);
    }
    return _doc = doc;
  }

 private:
  static Score Prepare(Leaf& leaf, ColumnArgsFetcher& fetcher) {
    if constexpr (kOneField) {
      return leaf.PrepareFieldScore();
    } else {
      return {.fetcher = &fetcher, .score = leaf.PrepareScore()};
    }
  }

  doc_id_t From(doc_id_t min) {
    SDB_ASSERT(doc_limits::valid(min));
    auto doc = _doc;
    if (doc < min) {
      doc = _leaf.Seek(min);
    }
    return doc;
  }

  void Settle(doc_id_t min, const doc_id_t* IRS_RESTRICT docs,
              const score_t* IRS_RESTRICT batch, scores_size_t n,
              score_t* IRS_RESTRICT scores) const {
    Resolve(_merge, [&]<ScoreMergeType Merge> IRS_FORCE_INLINE {
      for (scores_size_t i = 0; i != n; ++i) {
        const uint32_t offset = docs[i] - min;
        irs::Merge<Merge>(scores[offset], batch[i]);
      }
    });
  }

  Leaf _leaf;
  Score _score;
  ScoreMergeType _merge;
  doc_id_t _doc = doc_limits::kInvalid;
};

template<typename Node>
using ByWalkDocs = Impl<WalkDocs<Node>>;

template<typename Node>
using ByWalkScored = Impl<WalkScored<Node>>;

template<typename Node>
using WalkConstantScored = ByWalkScored<lead::ConstantScored<Node>>;

}  // namespace irs::fill
