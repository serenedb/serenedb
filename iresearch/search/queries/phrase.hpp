////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2022 ArangoDB GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
///
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <algorithm>
#include <cmath>
#include <limits>

#include "iresearch/search/match/phrase_hits.hpp"
#include "iresearch/search/match/phrase_matcher.hpp"
#include "iresearch/search/queries/builder_impl.hpp"
#include "iresearch/search/queries/estimate.hpp"
#include "iresearch/search/queries/phrase_state.hpp"
#include "iresearch/search/queries/prepared_state_visitor.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/meta/empty.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/utils/sync/lazy.hpp"

namespace irs {

class PhraseQuery : public QueryBuilder {
 public:
  using Positions = containers::Fixed<TermInterval>;

  static constexpr IndexFeatures kRequiredFeatures =
    IndexFeatures::Freq | IndexFeatures::Pos;

  PhraseQuery(const SegmentView& segment, PhraseState&& state,
              Positions&& positions, score_t boost, PosAttr::value_t slop = 0,
              PosAttr::value_t max_width = 0) noexcept
    : QueryBuilder{segment},
      boost{boost},
      state{std::move(state)},
      positions{std::move(positions)},
      slop{this->positions.size() > 1 ? slop : PosAttr::value_t{0}},
      max_width{this->positions.size() > 1 ? max_width : PosAttr::value_t{0}},
      has_intervals{this->positions.size() > 1 &&
                    absl::c_any_of(this->positions,
                                   [](const auto& pos) {
                                     return pos.offs_max != pos.offs_min;
                                   })},
      has_open{absl::c_any_of(this->positions, [](const auto& pos) {
        return pos_limits::IsOpenGap(pos.offs_max);
      })} {
    SDB_ASSERT(this->state.Slots() != 0);
    uint64_t least = std::numeric_limits<uint64_t>::max();
    const double docs_count =
      static_cast<double>(std::max<uint64_t>(segment.Docs(), 1));
    double density = 1.0;
    uint64_t postings = 0;
    uint32_t leaves = 0;
    const std::span<const PostingMeta> metas{this->state.metas.data(),
                                             this->state.metas.size()};
    const bool fixed = this->state.Fixed();
    for (size_t i = 0, n = this->state.Slots(); i != n; ++i) {
      uint64_t slot = 0;
      for (auto j = this->state.offsets[i]; j != this->state.offsets[i + 1];
           ++j) {
        slot += metas[j].docs_count;
      }
      if (slot < least) {
        least = slot;
        rarest = static_cast<uint32_t>(i);
      }
      density *=
        std::sqrt(std::min(static_cast<double>(slot), docs_count) / docs_count);
      if (fixed && absl::c_linear_search(metas.first(i), metas[i])) {
        continue;
      }
      postings += slot;
      leaves += this->state.offsets[i + 1] - this->state.offsets[i];
    }
    _kind = QueryKind::Phrase;
    _estimate_max = ClampEstimate(least, segment);
    _estimate_matches = static_cast<uint32_t>(std::ceil(
      std::sqrt(static_cast<double>(_estimate_max) * docs_count) * density));
    _postings = postings;
    _leaves = leaves;
  }

  score_t Boost() const noexcept final { return boost; }

  score_t boost;
  PhraseState state;
  Positions positions;
  PosAttr::value_t slop{0};
  PosAttr::value_t max_width{0};
  uint32_t rarest = 0;
  duckdb::ClientContext* client = nullptr;
  bool has_intervals;
  bool has_open;
};

template<bool Fixed>
class PhraseQueryOf
  : public QueryBuilderImpl<PhraseQueryOf<Fixed>, PhraseQuery> {
  using Base = QueryBuilderImpl<PhraseQueryOf, PhraseQuery>;

 public:
  PhraseQueryOf(const SegmentView& segment, PhraseState&& state,
                PhraseQuery::Positions&& positions, score_t boost,
                PosAttr::value_t slop = 0,
                PosAttr::value_t max_width = 0) noexcept
    : Base{segment, std::move(state), std::move(positions), boost,
           slop,    max_width} {
    SDB_ASSERT(this->state.Fixed() == Fixed);
  }

  void Visit(PreparedStateVisitor& visitor, score_t boost) const final {
    visitor.Visit(*this, this->state, boost * this->boost);
  }

  const detail::PhraseHits& Hits() const
    requires(!Fixed)
  {
    return _hits.Get([&] { return detail::ReadPhrase(*this); });
  }

 private:
  [[no_unique_address]] utils::Need<!Fixed, Lazy<detail::PhraseHits>> _hits;
};

extern template class QueryBuilderImpl<FixedPhraseQuery, PhraseQuery>;
extern template class QueryBuilderImpl<VariadicPhraseQuery, PhraseQuery>;

}  // namespace irs
