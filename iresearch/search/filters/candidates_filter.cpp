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

bool Candidates::Covers(const SegmentView& segment, irs::field_id id,
                        uint64_t rows) const {
  if (options().kinds.empty()) {
    return true;
  }
  uint64_t covered = 0;
  for (const auto kind : options().kinds) {
    if (const auto* list =
          segment.Field(id, {.layout = dict().layout, .member = kind})) {
      covered += list->docs_count();
    }
  }
  return covered == rows;
}

QueryBuilder::ptr Candidates::PrepareSegment(const SegmentView& segment,
                                             const PrepareContext& ctx) const {
  const auto id = ResolveField(segment);
  const auto* present = segment.Field(id, dict());
  if (!present) {
    return QueryBuilder::Empty();
  }
  const auto rows = present->docs_count();
  if (Covers(segment, id, rows)) {
    TermBudget budget{ctx, rows};
    options().condition->AccountTerms(segment, budget);
    if (!budget.Exceeded()) {
      return PrepareFilter(*options().condition, segment, ctx);
    }
  }
  return ByTerm::PrepareSegment(segment, ctx, present, kSlotTerm);
}

bool Candidates::Prefetch(const SegmentView& segment) const {
  return options().condition->Prefetch(segment);
}

}  // namespace irs
