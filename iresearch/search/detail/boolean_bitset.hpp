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

#include <optional>
#include <span>
#include <utility>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/bitset_build.hpp"
#include "iresearch/search/detail/bitset_of.hpp"
#include "iresearch/search/detail/boolean_groups.hpp"
#include "iresearch/search/detail/fold_reach.hpp"
#include "iresearch/search/detail/plan.hpp"
#include "iresearch/search/detail/resolve.hpp"

namespace irs::detail {

std::optional<BitsetBuckets> PlanConjunctionFold(
  std::span<const PostingClause> terms,
  std::span<const QueryBuilder::ptr> filters, const SegmentView& segment);

std::optional<BitsetBuckets> PlanBooleanFold(const BooleanGroups& groups,
                                             const SegmentView& segment,
                                             uint64_t fold_postings,
                                             const FoldEmit& emit);

template<typename Result>
Result MakeConjunctionBitset(std::span<const PostingClause> terms,
                             std::span<const QueryBuilder::ptr> filters,
                             const SegmentView& segment, TableFilter* table) {
  auto buckets = PlanConjunctionFold(terms, filters, segment);
  if (!buckets) {
    return {};
  }
  return MakeBitsetNode<Result>(std::move(*buckets), SegmentDoc(segment),
                                static_cast<doc_id_t>(segment.Docs()), table);
}

template<typename Result>
Result MakeBooleanBitset(const BooleanGroups& groups,
                         const SegmentView& segment, TableFilter* table) {
  const auto docs_count = static_cast<doc_id_t>(segment.Docs());
  if (!FoldReachesSegment(docs_count)) {
    return {};
  }
  auto buckets =
    PlanBooleanFold(groups, segment, kFoldPostings<Result>, kFoldEmit<Result>);
  if (!buckets) {
    return {};
  }
  return MakeBitsetNode<Result>(std::move(*buckets), SegmentDoc(segment),
                                docs_count, table);
}

}  // namespace irs::detail
