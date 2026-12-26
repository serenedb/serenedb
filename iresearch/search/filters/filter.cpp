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
#include "iresearch/search/queries/boolean_query.hpp"
#include "iresearch/search/queries/query_builder_plans.hpp"
#include "iresearch/utils/singleton.hpp"

namespace irs {

struct EmptyQueryBuilder : public QueryBuilderImpl<EmptyQueryBuilder> {
 public:
  EmptyQueryBuilder() noexcept
    : QueryBuilderImpl{SegmentView::Empty(), 0, QueryKind::Empty} {}

  void Visit(PreparedStateVisitor&, score_t) const final {}

  score_t Boost() const noexcept final { return kNoBoost; }
};

QueryBuilder::ptr QueryBuilder::Empty() {
  static EmptyQueryBuilder query;
  return ptr{&query};
}

bool QueryBuilder::IsEmpty(const QueryBuilder& query) noexcept {
  return query.Kind() == QueryKind::Empty;
}

PrepareCollector::ptr Filter::MakeCollectorImpl(const Scorer*, StatsArena&,
                                                uint32_t) const {
  return nullptr;
}

QueryBuilder::ptr PrepareAnyField(
  const SegmentView& segment, const FieldRef& field, DictRef dict,
  const PrepareContext& ctx,
  absl::FunctionRef<QueryBuilder::ptr(const TermReader*)> prepare) {
  auto builder = AnyFieldBuilder(segment, ctx);
  VisitReaders(segment, field, dict, [&](const TermReader& reader) {
    builder.Add(prepare(&reader), Occur::Should);
  });
  return builder.Finish();
}

Filter::ptr Filter::empty() { return std::make_unique<Empty>(); }

TermIterator::ptr Filter::CompileTermIterator(const TermReader& reader) const {
  auto predicate = CompileTermPredicate();
  if (!predicate) {
    return nullptr;
  }
  auto it = reader.iterator();
  SDB_ASSERT(it);
  return std::make_unique<FilteredTermIterator>(std::move(it),
                                                std::move(predicate));
}

uint64_t Filter::TermsToRead(const TermReader& reader) const {
  return reader.size();
}

QueryBuilder::ptr Empty::PrepareSegment(const SegmentView&,
                                        const PrepareContext&) const {
  return QueryBuilder::Empty();
}

}  // namespace irs
