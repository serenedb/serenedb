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

#include <absl/algorithm/container.h>
#include <absl/status/status.h>

#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <iresearch/analysis/token_sinks.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/string.hpp>
#include <numeric>
#include <ranges>
#include <tuple>

#include "ts_common.hpp"

namespace sdb::connector {

void BuildFtsTerm(BoolTarget parent, const FilterContext& ctx,
                  const SearchColumnInfo& column_info,
                  const duckdb::Value& value) {
  std::ignore = TakeMinMatch(ctx);
  if (value.IsNull()) {
    AddFilter<irs::Empty>(parent);
    return;
  }

  irs::TermClause clause{
    .scorer = LeafScorer(column_info),
    .boost = ctx.boost,
  };
  // SetupTermClause declines for unsupported column types (it is shared with
  // the speculative comparison path); under ts_* syntax that is a user error.
  const auto exact = ExactColumnValue(column_info.logical_type, value);
  SDB_ASSERT(exact);
  irs::containers::OwnedString term{parent.node->get_allocator()};
  if (auto s = SetupTermClause(clause, term, column_info, *exact); !s.ok()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG(s.message()),
      ERR_HINT("The value's type must match the column's indexed type."));
  }
  MaybeNegated(parent, ctx, column_info).Add(clause, std::move(term));
}

namespace {

template<typename Tokens>
void AnalyzeText(irs::analysis::Tokenizer& analyzer, std::string_view text,
                 Tokens& tokens, irs::TrackedAllocator<> alloc) {
  irs::LocalBudget budget{alloc};
  irs::ValueAnalyzer value_analyzer{irs::TrackedAllocator<>{budget}};
  if (!value_analyzer.Analyze(analyzer, duckdb::string_t::Unsafe(text),
                              tokens)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Failed to analyse '", text, "'"),
                    ERR_HINT("The column's analyzer rejected the input text."));
  }
}

irs::BooleanFilter& AddGroupTerms(BoolTarget parent, irs::field_id field,
                                  irs::DictRef dict, TokenGroups& groups,
                                  uint32_t group) {
  auto& node = AddTermSet(parent, field, dict, groups.Terms(),
                          groups.Begin(group), groups.End(group), 1);
  node.SetMergeType(irs::ScoreMergeType::Max);
  return node;
}

void AddTokenGroup(BoolTarget parent, irs::field_id field, irs::DictRef dict,
                   TokenGroups& groups, uint32_t group,
                   const irs::Scorer* scorer) {
  SDB_ASSERT(!groups.Group(group).empty());
  if (groups.Group(group).size() == 1) {
    AddTerm(parent, field, dict, groups.Terms().Take(groups.Begin(group)),
            irs::kNoBoost, scorer);
    return;
  }
  AddGroupTerms(parent, field, dict, groups, group).SetScorer(scorer);
}

}  // namespace

void TokenGroups::Append(std::span<const duckdb::string_t> terms,
                         std::span<const uint32_t> pos) {
  SDB_ASSERT(terms.size() == pos.size());
  _terms.reserve(_terms.size() + terms.size());
  for (size_t i = 0; i < terms.size();) {
    size_t end = i + 1;
    while (end < terms.size() && pos[end] == pos[i]) {
      ++end;
    }
    const auto from = _terms.size();
    _ends.push_back(static_cast<uint32_t>(from));
    for (size_t k = i; k < end; ++k) {
      _terms.push_back(terms[k].AsView());
    }
    _terms.SortUnique(from);
    _ends.back() = static_cast<uint32_t>(_terms.size());
    i = end;
  }
}

void TokenGroups::Push(std::string_view term) {
  _ends.push_back(static_cast<uint32_t>(_terms.size()));
  _terms.push_back(term);
  _ends.back() = static_cast<uint32_t>(_terms.size());
}

void AddTokenGroups(BoolTarget parent, irs::field_id field, irs::DictRef dict,
                    TokenGroups& groups, size_t min_match, irs::score_t boost,
                    const irs::Scorer* scorer) {
  SDB_ASSERT(!groups.empty());
  irs::TrackedVector<uint32_t> order(
    groups.size(),
    irs::TrackedAllocator<uint32_t>{parent.node->get_allocator()});
  std::iota(order.begin(), order.end(), uint32_t{0});
  absl::c_sort(order, [&](uint32_t lhs, uint32_t rhs) {
    return absl::c_lexicographical_compare(groups.Group(lhs),
                                           groups.Group(rhs));
  });
  order.erase(std::ranges::unique(order,
                                  [&](uint32_t lhs, uint32_t rhs) {
                                    return absl::c_equal(groups.Group(lhs),
                                                         groups.Group(rhs));
                                  })
                .begin(),
              order.end());
  min_match = std::min(min_match, order.size());
  const bool stacked = absl::c_any_of(
    order, [&](uint32_t group) { return groups.Group(group).size() > 1; });
  if (!stacked) {
    if (order.size() == 1) {
      AddTerm(parent, field, dict,
              groups.Terms().Take(groups.Begin(order.front())), boost, scorer);
      return;
    }
    irs::containers::TrackedStrings terms{parent.node->get_allocator()};
    terms.reserve(order.size());
    for (const auto group : order) {
      terms.push_back(groups.Terms().Take(groups.Begin(group)));
    }
    auto& node = AddTermSet(parent, field, dict, std::move(terms), min_match);
    node.SetBoost(boost);
    node.SetScorer(scorer);
    return;
  }
  if (order.size() == 1) {
    auto& node = AddGroupTerms(parent, field, dict, groups, order.front());
    node.SetBoost(boost);
    node.SetScorer(scorer);
    return;
  }
  const bool all = min_match >= order.size();
  const auto node =
    AddGroup(parent, all ? irs::Occur::Must : irs::Occur::Should);
  node.node->SetBoost(boost);
  for (const auto group : order) {
    AddTokenGroup(node, field, dict, groups, group, scorer);
  }
  if (!all) {
    SetMinMatch(*node.node, min_match);
  }
}

void BuildFtsTokens(BoolTarget parent, const FilterContext& ctx,
                    const SearchColumnInfo& column_info, std::string_view text,
                    bool require_all) {
  if (column_info.logical_type.id() != duckdb::LogicalTypeId::VARCHAR &&
      column_info.logical_type.id() != duckdb::LogicalTypeId::BLOB) {
    BuildFtsTerm(parent, ctx, column_info, duckdb::Value(text));
    return;
  }
  const uint32_t value_min_match = require_all ? 0 : TakeMinMatch(ctx);
  irs::LocalBudget budget{ctx.Alloc()};
  irs::ValueTokens<irs::TokenLayout::TermsPos> tokens{
    ctx.tokenizer.Traits(), irs::TrackedAllocator<>{budget}};
  AnalyzeText(ctx.tokenizer, text, tokens, ctx.Alloc());
  if (tokens.terms().empty()) {
    AddMaybeNegated<irs::Empty>(parent, ctx, column_info);
    return;
  }
  TokenGroups groups{parent.node->get_allocator()};
  groups.Append(tokens.terms(), tokens.pos());
  const auto min_match = require_all
                           ? groups.size()
                           : size_t{std::max(value_min_match, uint32_t{1})};
  AddTokenGroups(MaybeNegated(parent, ctx, column_info), column_info.field_id,
                 TextOf(column_info), groups, min_match, ctx.boost);
}

void BuildFtsWord(BoolTarget parent, const FilterContext& ctx,
                  const SearchColumnInfo& column_info, std::string_view text) {
  irs::LocalBudget budget{ctx.Alloc()};
  irs::ValueTokens<irs::TokenLayout::TermsPos> tokens{
    ctx.tokenizer.Traits(), irs::TrackedAllocator<>{budget}};
  AnalyzeText(ctx.tokenizer, text, tokens, ctx.Alloc());
  const auto pos = tokens.pos();
  if (!pos.empty() && pos.front() != pos.back()) {
    BuildFtsPhrase(parent, ctx, column_info, text);
  } else {
    BuildFtsTokens(parent, ctx, column_info, text, /*require_all=*/true);
  }
}

void FromTerm(BoolTarget parent, const FilterContext& ctx,
              const SearchColumnInfo& column_info,
              const duckdb::BoundFunctionExpression& func) {
  if (func.GetChildren().size() != 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("bare-string term expects 1 argument (text), got ",
                            func.GetChildren().size()),
                    ERR_HINT("Example: 'word' (bare-string literal)."));
  }
  std::string text;
  GetVarcharArg(*func.GetChildren()[0], text,
                {"term text", "Example: 'word' (bare-string literal)."});
  BuildFtsTerm(parent, ctx, column_info, duckdb::Value(text));
}

}  // namespace sdb::connector
