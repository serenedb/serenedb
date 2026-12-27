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

#include <memory>
#include <utility>

#include "iresearch/search/detail/multiterm_collector.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/search/queries/multiterm_query.hpp"

namespace irs {

template<typename Terms>
QueryBuilder::ptr PrepareTerms(const SegmentView& segment,
                               const PrepareContext& ctx,
                               const TermReader& reader, ScoreMergeType merge,
                               Terms& terms) {
  auto query = std::make_unique<MultiTermQuery>(segment, ctx.boost, merge);
  MultiTermVisitor visitor{ctx, query->State(), reader};
  if (terms.next()) {
    VisitTerms(terms, visitor);
  }
  return MultiTermQuery::Finish(std::move(query), ctx);
}

}  // namespace irs
