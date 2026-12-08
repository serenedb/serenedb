////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2016 by EMC Corporation, All Rights Reserved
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
/// Copyright holder is EMC Corporation
///
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#include "filter.hpp"

#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/queries/query_builder_impl.tpp"
#include "iresearch/utils/singleton.hpp"

namespace irs {

struct EmptyQueryBuilder : public QueryBuilderImpl<EmptyQueryBuilder> {
 public:
  EmptyQueryBuilder() noexcept
    : QueryBuilderImpl{SegmentView::Empty(), 0, QueryKind::Empty} {}

  void Visit(PreparedStateVisitor&, score_t) const final {}

  score_t Boost() const noexcept final { return kNoBoost; }
};

QueryBuilder::ptr QueryBuilder::Empty(QueryMemory& memory) {
  return MakeArenaUnique<EmptyQueryBuilder>(memory);
}

bool QueryBuilder::IsEmpty(const QueryBuilder& query) noexcept {
  return query.Kind() == QueryKind::Empty;
}

PrepareCollector::ptr Filter::MakeCollectorImpl(const Scorer*, StatsArena&,
                                                uint32_t) const {
  return nullptr;
}

Filter::ptr Filter::empty(TrackedAllocator<> alloc) {
  return MakeTrackedObject<Empty>(alloc);
}

TermIterator::ptr Filter::CompileTermIterator(const TermReader& reader,
                                              ArenaAllocator& arena) const {
  auto predicate = CompileTermPredicate();
  if (!predicate) {
    return nullptr;
  }
  return MakeArenaUnique<FilteredTermIterator>(arena, reader.iterator(arena),
                                               std::move(predicate));
}

QueryBuilder::ptr Empty::PrepareSegment(const SegmentView&,
                                        const PrepareContext& ctx) const {
  return QueryBuilder::Empty(ctx.memory);
}

}  // namespace irs
