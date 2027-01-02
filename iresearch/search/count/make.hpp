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
#include <span>
#include <vector>

#include "iresearch/search/count/root.hpp"
#include "iresearch/search/plan/plan.hpp"
#include "iresearch/search/plan/resolve.hpp"
#include "iresearch/search/plan/table_filter.hpp"
#include "iresearch/search/queries/term_state.hpp"

namespace irs::count {

Root::ptr MakeRoot(const QueryBuilder& query, const Context& ctx = {},
                   const QueryBuilder* only = nullptr);

Root::ptr MakeConstant(uint64_t count);

Root::ptr MakeAllCount(doc_id_t count);

Root::ptr MakeTermCount(const detail::PostingClause& posting, bool partial);

Root::ptr MakeSum(Root::ptr lhs, Root::ptr rhs);

Root::ptr MakeSum(std::vector<Root::ptr> parts);

template<typename Term>
Root::ptr MakeTermsSum(std::span<const Term> terms, const TermReader* field,
                       const Context& ctx) {
  std::vector<Root::ptr> counts;
  counts.reserve(terms.size());
  for (const auto& term : terms) {
    counts.push_back(MakeTermCount(detail::ClauseOf(term, field), ctx.partial));
  }
  return MakeSum(std::move(counts));
}

Root::ptr MakeLiveTerm(const detail::PostingClause& term,
                       const SegmentView& segment);

}  // namespace irs::count
