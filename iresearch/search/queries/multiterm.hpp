////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2019 ArangoDB GmbH, Cologne, Germany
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

#include <memory>

#include "iresearch/search/plan/plan.hpp"
#include "iresearch/search/queries/builder_impl.hpp"
#include "iresearch/search/queries/estimate.hpp"
#include "iresearch/search/queries/multiterm_state.hpp"
#include "iresearch/search/terms/multiterm_collector.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace irs {

class MultiTermQuery : public QueryBuilderImpl<MultiTermQuery> {
 public:
  explicit MultiTermQuery(const SegmentView& segment, score_t boost,
                          ScoreMergeType merge_type,
                          TrackedAllocator<char> memory)
    : QueryBuilderImpl{segment, 0, QueryKind::Terms},
      _state{memory},
      _boost{boost},
      _merge_type{merge_type} {}

  MultiTermState& State() noexcept { return _state; }

  static QueryBuilder::ptr Finish(std::unique_ptr<MultiTermQuery> query,
                                  const PrepareContext& ctx);

  const MultiTermState& State() const noexcept { return _state; }

  ScoreMergeType MergeType() const noexcept { return _merge_type; }

  void Visit(PreparedStateVisitor& visitor, score_t boost) const final {
    visitor.Visit(*this, _state, boost * _boost);
  }

  score_t Boost() const noexcept final { return _boost; }

 private:
  MultiTermState _state;
  score_t _boost;
  ScoreMergeType _merge_type;
};

extern template class QueryBuilderImpl<MultiTermQuery>;

template<typename Terms, typename... Args>
QueryBuilder::ptr PrepareTermsOf(const SegmentView& segment,
                                 const PrepareContext& ctx,
                                 const TermReader* reader, ScoreMergeType merge,
                                 const Args&... args) {
  if (!reader) {
    return QueryBuilder::Empty();
  }
  auto query =
    std::make_unique<MultiTermQuery>(segment, ctx.boost, merge, ctx.memory);
  MultiTermVisitor visitor{ctx, query->State(), *reader};
  Terms terms{*reader, args...};
  if (!terms.next()) {
    return QueryBuilder::Empty();
  }
  VisitTerms(terms, visitor);
  return MultiTermQuery::Finish(std::move(query), ctx);
}

}  // namespace irs
