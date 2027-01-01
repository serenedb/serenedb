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

#include <cstdint>
#include <memory>
#include <utility>

#include "iresearch/search/docs/boolean_bitset.hpp"
#include "iresearch/search/docs/boolean_window.hpp"
#include "iresearch/search/docs/make.hpp"
#include "iresearch/search/docs/walk.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/search/lead/boolean_sparse.hpp"
#include "iresearch/search/plan/plan.hpp"
#include "iresearch/search/plan/root_family.hpp"
#include "iresearch/utils/meta/empty.hpp"

namespace irs::docs {

struct Family : detail::DocsRootFamily<Context, Walk, BooleanWindow> {
  static constexpr bool kWindowLeadDrains = true;
  static constexpr bool kSparseNegation = false;

  static Result PlanChild(const QueryBuilder& child, const Context& ctx,
                          ScoreMergeType) {
    return child.PlanDocs(ctx);
  }

  static Result MakePosting(const detail::PostingClause& posting,
                            const SegmentView& segment, const Context& ctx,
                            ScoreMergeType);

  static Result MakeAll(const SegmentView& segment, const Context& ctx,
                        ScoreMergeType, score_t score);

  static Result Make(const HnswQuery& query, const Context& ctx);

  static Result Make(const ExactVectorQuery& query, const Context& ctx);

  static Result Make(const EmptyQueryBuilder&, const Context&) {
    return std::make_unique<Empty>();
  }
};

}  // namespace irs::docs
