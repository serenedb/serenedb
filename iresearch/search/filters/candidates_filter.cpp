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

#include "iresearch/search/filters/candidates_filter.hpp"

#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/term_budget.hpp"
#include "iresearch/search/filters/query_profile.hpp"
#include "iresearch/search/filters/term_filter.hpp"

namespace irs {

bool HoldsOnly(const SegmentView& segment, const TermReader& present,
               std::span<const DictMember> kinds) {
  const auto& meta = present.meta();
  uint64_t rows = 0;
  for (const auto kind : kinds) {
    if (const auto* list = segment.Field(
          meta.id, {.layout = meta.dict.layout, .member = kind})) {
      rows += list->docs_count();
    }
  }
  return rows == present.docs_count();
}

QueryBuilder::ptr Candidates::PrepareSegment(const SegmentView& segment,
                                             const PrepareContext& ctx) const {
  const auto* present = Reader(segment);
  if (!present) {
    return QueryBuilder::Empty();
  }
  const auto& kinds = options().kinds;
  if (kinds.empty() || HoldsOnly(segment, *present, kinds)) {
    TermBudget budget{ctx, present->docs_count()};
    options().condition->AccountTerms(segment, budget);
    if (!budget.Exceeded()) {
      return PrepareFilter(*options().condition, segment, ctx);
    }
  }
  return ByTerm::PrepareSegment(segment, ctx, present, kSlotTerm);
}

bool Candidates::Prefetch(const SegmentView& segment, bool wait) const {
  return options().condition->Prefetch(segment, wait);
}

}  // namespace irs
