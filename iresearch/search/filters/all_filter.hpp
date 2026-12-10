////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2017 ArangoDB GmbH, Cologne, Germany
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

#include "iresearch/search/detail/term_iterator.hpp"
#include "iresearch/search/queries/query_builder_impl.hpp"
#include "iresearch/utils/string.hpp"

namespace irs {

class AllQuery : public QueryBuilderImpl<AllQuery> {
 public:
  explicit AllQuery(const SegmentView& segment, score_t boost)
    : QueryBuilderImpl{segment, static_cast<uint32_t>(segment.Docs()),
                       QueryKind::All},
      _boost{boost} {}

  void Visit(PreparedStateVisitor&, score_t) const final {}

  score_t Boost() const noexcept final { return _boost; }

 private:
  score_t _boost;
};

extern template class QueryBuilderImpl<AllQuery>;

class All : public Filter {
 public:
  using Filter::Filter;

  QueryBuilder::ptr PrepareSegment(const SegmentView& segment,
                                   const PrepareContext& ctx) const final;

  PrepareCollector::ptr MakeCollectorImpl(const Scorer* scorer,
                                          StatsArena& stats,
                                          uint32_t threads) const final;

  TypeInfo::type_id type() const noexcept final { return irs::Type<All>::id(); }

  TermPredicate::ptr CompileTermPredicate() const final {
    return MakeTermPredicate(get_allocator(), AcceptAllTerms{});
  }

  TermIterator::ptr CompileTermIterator(const TermReader& reader,
                                        ArenaAllocator& arena) const final;
};

QueryBuilder::ptr MakeAllQuery(const SegmentView& segment,
                               const PrepareContext& ctx, score_t boost);

}  // namespace irs
