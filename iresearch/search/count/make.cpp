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

#include "iresearch/search/count/make.hpp"

#include <span>

#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/bitset/fold_reach.hpp"
#include "iresearch/search/count/disjoint.hpp"
#include "iresearch/search/count/family.hpp"
#include "iresearch/search/count/subtract.hpp"
#include "iresearch/search/plan/make_term.hpp"
#include "iresearch/search/plan/profile.hpp"
#include "iresearch/search/queries/multiterm.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs::count {
namespace {

Root::ptr PlanTerms(const MultiTermQuery& query, const Context& ctx) {
  const auto& state = query.State();
  const auto* const field = state.Reader();
  const std::span<const MultiTermState::Entry> terms{state.Terms()};
  if (!ctx.table &&
      SubtractsPair(terms, static_cast<doc_id_t>(query.Segment().Docs()))) {
    if (auto subtracted = MakeSubtractDisjunction(
          detail::ClauseOf(terms.front(), field),
          detail::ClauseOf(terms.back(), field), query.Segment(), ctx)) {
      return subtracted;
    }
  }
  return detail::MakeQuery<Family>(query, ctx);
}

}  // namespace

Root::ptr MakeRoot(const QueryBuilder& query, const Context& ctx,
                   const QueryBuilder* only) {
  const auto& counted = only ? *only : query;
  if (counted.Kind() == QueryKind::Empty) {
    return MakeConstant(0);
  }
  const detail::FoldReachScope reach{ctx.span};
  return ProfileRoot(query, ctx, [&](const Context& profiled) {
    return counted.PlanCount(profiled);
  });
}

Root::ptr Family::Make(const MultiTermQuery& query, const Context& ctx) {
  const auto* const field = query.State().Reader();
  SDB_ASSERT(field);
  const auto& segment = query.Segment();
  if (!ctx.table && field->single_valued &&
      segment.LiveDocs() == segment.Docs()) {
    return MakeWholeCount(query.Postings(), ctx, [&query, field, ctx] {
      return MakeTermsSum(std::span{query.State().Terms()}, field, ctx);
    });
  }
  return PlanTerms(query, ctx);
}

}  // namespace irs::count
