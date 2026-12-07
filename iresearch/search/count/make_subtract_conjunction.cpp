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

#include <span>
#include <utility>
#include <vector>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/count/family.hpp"
#include "iresearch/search/count/subtract.hpp"
#include "iresearch/search/detail/boolean_builder.hpp"
#include "iresearch/search/detail/collect.hpp"

namespace irs::count {

Root::ptr MakeSubtractConjunction(std::span<const detail::PostingClause> terms,
                                  std::span<const QueryBuilder* const> filters,
                                  const SegmentView& segment,
                                  const Context& ctx) {
  SDB_ASSERT(terms.size() + filters.size() == 2);
  SDB_ASSERT(!ctx.table);
  const duckdb::InputFile* doc = nullptr;
  if (!detail::WindowTerms(terms, filters, nullptr, doc)) {
    return {};
  }
  const auto docs_count = static_cast<doc_id_t>(segment.Docs());
  auto disjunction = detail::builder::MakeDisjunctionOfTerms<Family>(
    terms, nullptr, doc, docs_count, ctx);
  if (!disjunction) {
    return {};
  }
  return MakeArenaUnique<Subtract>(
    ctx.memory,
    MakeSum(ctx.memory, MakeTermCount(ctx.memory, terms.front(), ctx.partial),
            MakeTermCount(ctx.memory, terms.back(), ctx.partial)),
    std::move(disjunction), ctx.partial);
}

}  // namespace irs::count
