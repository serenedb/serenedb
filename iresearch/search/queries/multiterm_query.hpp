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
#include <span>

#include "iresearch/search/detail/bitset_storage.hpp"
#include "iresearch/search/detail/estimate.hpp"
#include "iresearch/search/detail/plan.hpp"
#include "iresearch/search/queries/multiterm_state.hpp"
#include "iresearch/search/queries/query_builder_impl.hpp"

namespace irs {

class MultiTermQuery : public QueryBuilderImpl<MultiTermQuery> {
 public:
  explicit MultiTermQuery(const SegmentView& segment, score_t boost,
                          ScoreMergeType merge_type)
    : QueryBuilderImpl{segment, 0, QueryKind::Terms},
      _boost{boost},
      _merge_type{merge_type} {}

  MultiTermState& State() noexcept { return _state; }

  static QueryBuilder::ptr Finish(std::unique_ptr<MultiTermQuery> query,
                                  const PrepareContext& ctx);

  static bool CollectsOnce(const SegmentView& segment, uint64_t terms,
                           uint64_t docs) noexcept;

  static QueryBuilder::ptr Collected(
    const SegmentView& segment, std::span<const detail::PostingClause> terms,
    uint64_t docs);

  static QueryBuilder::ptr Joined(QueryBuilder::ptr lhs, QueryBuilder::ptr rhs);

  const MultiTermState& State() const noexcept { return _state; }

  const detail::BitsetStorage* Docs() const noexcept {
    return _docs.Owned() ? &_docs : nullptr;
  }

  ScoreMergeType MergeType() const noexcept { return _merge_type; }

  void Visit(PreparedStateVisitor& visitor, score_t boost) const final;

  score_t Boost() const noexcept final { return _boost; }

 private:
  void SetDocs(detail::BitsetStorage&& docs);

  MultiTermState _state;
  detail::BitsetStorage _docs;
  score_t _boost;
  ScoreMergeType _merge_type;
};

extern template class QueryBuilderImpl<MultiTermQuery>;

}  // namespace irs
