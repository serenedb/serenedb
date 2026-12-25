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

#include <limits>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/bitset_build.hpp"
#include "iresearch/search/detail/bitset_of.hpp"
#include "iresearch/search/detail/boolean_groups.hpp"
#include "iresearch/search/detail/collect.hpp"
#include "iresearch/search/detail/exclusion_of.hpp"
#include "iresearch/search/detail/plan.hpp"
#include "iresearch/search/detail/resolve.hpp"
#include "iresearch/search/queries/multiterm_query.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace irs::detail {

template<typename Result, typename P = NoPins, typename Term>
Result MakeConjunctionBitset(std::span<const Term> terms,
                             std::span<const QueryBuilder::ptr> filters,
                             const TermReader* field,
                             const SegmentView& segment, TableFilter* table) {
  SDB_ASSERT(terms.size() + filters.size() > 1);
  const auto* const doc = SegmentDoc(segment);
  BitsetBuckets buckets;
  if (!CollectConjunctionBuckets(terms, filters, field, buckets)) {
    return {};
  }
  const auto docs_count = static_cast<doc_id_t>(segment.Docs());
  if (!TakeConjunctionFold(buckets, doc, docs_count,
                           HeadEstimate(terms, filters))) {
    return {};
}
  return MakeBitsetNode<Result, P>(std::move(buckets), doc, docs_count, table);
}

struct ExcludeFills {
  std::vector<const QueryBuilder*> children;
  double cost = 0;
};


}  // namespace irs::detail
