////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <absl/strings/str_split.h>

#include "iresearch/types/operator/cast.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/distance/string_distance.hpp"
#include "iresearch/utils/error/binder_exception.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/lambda.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/column_qualifier.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {

idx_t ExpressionBinder::ScopeCount() const {
  return binder.GetEnclosingScopes().size() + 1;
}

ExpressionBinder& ExpressionBinder::ScopeAt(idx_t depth) {
  D_ASSERT(depth < ScopeCount());
  if (depth == 0) {
    return *this;
  }
  // the enclosing scopes are stored outermost first, so the index is counted
  // from the back
  auto& enclosing = binder.GetEnclosingScopes();
  return enclosing[enclosing.size() - depth];
}

absl::InlinedVector<idx_t, 8> ExpressionBinder::SearchOrder(idx_t start) const {
  const auto& enclosing = binder.GetEnclosingScopes();
  const auto is_last = [&](idx_t depth) {
    return depth == 0 ? searched_last
                      : enclosing[enclosing.size() - depth].get().searched_last;
  };
  absl::InlinedVector<idx_t, 8> order;
  order.reserve(ScopeCount());
  for (const bool last : {false, true}) {
    for (idx_t depth = start; depth < ScopeCount(); depth++) {
      if (is_last(depth) == last) {
        order.push_back(depth);
      }
    }
  }
  return order;
}

static ColumnError CombineMissingColumns(const Identifier& name,
                                         std::span<const Identifier> known,
                                         std::span<const Identifier> added) {
  irs::containers::FlatHashSet<std::string_view> seen;
  std::vector<std::pair<std::string, double>> scores;
  double best = 0;
  const auto rank = [&](const Identifier& identifier) {
    const std::string_view candidate = identifier.GetIdentifierName();
    if (!seen.insert(candidate).second) {
      return;
    }
    // the candidates might be in the form "table.column"
    auto candidate_column = candidate;
    for (auto part : absl::StrSplit(candidate, '.', absl::SkipEmpty())) {
      candidate_column = part;
    }
    const double cutoff = std::min(best, StringUtil::kSimilarityThreshold);
    const double similarity = irs::JaroSimilarity(
      irs::JaroMetric::JaroWinkler, irs::TextUnit::Character, candidate_column,
      name.GetIdentifierName(), cutoff);
    if (similarity >= cutoff) {
      scores.emplace_back(candidate, similarity);
      best = std::max(best, similarity);
    }
  };
  absl::c_for_each(known, rank);
  absl::c_for_each(added, rank);
  return ColumnNotFound(
    name, StringsToIdentifiers(StringUtil::TopNStrings(std::move(scores))));
}

void ExpressionBinder::CombineErrors(const Identifier& name,
                                     ColumnError& current, ColumnError added) {
  if (!added.error) {
    return;
  }
  // try to combine missing column exceptions in order to pick the most relevant
  // one
  if (current.similar && !current.similar->empty() && added.similar) {
    if (!added.similar->empty()) {
      current = CombineMissingColumns(name, *current.similar, *added.similar);
    }
    return;
  }

  // override the error with the new one
  // FIXME: the outermost scope searched always wins here, which can bury a more
  // specific error from the scope the reference was actually written in - e.g.
  // HAVING's "must appear in the GROUP BY clause" is replaced by an enclosing
  // scope's "table not found". Preserving the innermost error unless the outer
  // one is strictly more specific would read better, but it changes many
  // existing error messages, so it is left as is here.
  current = std::move(added);
}

ColumnResolution ExpressionBinder::ResolveColumn(ColumnRefExpression& colref,
                                                 std::span<const idx_t> scopes,
                                                 bool report_errors) {
  ColumnResolution result;
  const bool is_parameter = colref.MacroParameter().IsValid();
  const auto last_of_body = colref.IsMacroArgument()
                              ? binder.GetEnclosingScopes().size()
                              : binder.ScopesOfBody().size();
  for (idx_t place = 0; place < scopes.size(); place++) {
    const auto depth = scopes[place];
    if (depth > last_of_body) {
      continue;
    }
    auto& scope = ScopeAt(depth);
    result.place = place;
    auto qualifier = scope.CreateColumnQualifier();
    qualifier->report_errors = report_errors;
    ColumnError error;
    result.qualified = qualifier->QualifyColumnName(colref, error);
    if (result.qualified || (!is_parameter && (scope.ClaimsAlias(colref) ||
                                               scope.MatchesGroup(colref)))) {
      result.found = true;
      result.depth = depth;
      return result;
    }
    if (place == 0) {
      result.error = std::move(error);
    } else {
      CombineErrors(colref.GetColumnName(), result.error, std::move(error));
    }
  }
  return result;
}

ColumnResolution ExpressionBinder::ResolveMacroParameter(
  ColumnRefExpression& colref) {
  return colref.IsMacroArgument()
           ? ColumnResolution{}
           : ResolveColumn(colref, SearchOrder(0), false);
}

std::unique_ptr<ParsedExpression> ExpressionBinder::MacroParameterArgument(
  const ColumnRefExpression& colref) {
  auto& parameter = binder.global_binder_state
                      ->macro_parameters[colref.MacroParameter().GetIndex()];
  auto result = parameter.argument->Copy();
  for (idx_t i = parameter.names; i < colref.ColumnNames().size(); i++) {
    result = StructField(std::move(result), colref, i);
  }
  result->SetAlias(colref.GetAlias());
  return result;
}

//! Collect the column references that decide which scope owns an expression.
//! Subqueries are skipped: they bind in a chain of their own, so a column
//! inside one says nothing about this expression. Lambda parameters are skipped
//! for the same reason: they are bound by the lambda rather than by any scope,
//! so a parameter that happens to share a name with an outer column must not
//! pull the expression out to that scope.
static void CollectResolvableColumns(
  ParsedExpression& expr, std::vector<MacroParameterReference>& written,
  std::vector<identifier_set_t>& lambda_params,
  std::vector<std::reference_wrapper<ColumnRefExpression>>& result) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::SUBQUERY:
      return;
    case ExpressionClass::COLUMN_REF: {
      auto& col_ref = downCast<ColumnRefExpression>(expr);
      if (LambdaExpression::IsLambdaParameter(lambda_params, col_ref)) {
        return;
      }
      if (col_ref.IsMacroArgument() && col_ref.MacroParameter().IsValid()) {
        CollectResolvableColumns(
          *written[col_ref.MacroParameter().GetIndex()].argument, written,
          lambda_params, result);
        return;
      }
      if (col_ref.IsQualified() && col_ref.IsMacroArgument()) {
        return;
      }
      result.push_back(col_ref);
      return;
    }
    case ExpressionClass::LAMBDA: {
      auto& lambda = downCast<LambdaExpression>(expr);
      lambda_params.push_back(lambda.ParameterNames());
      // only the body can reference anything outside the lambda
      CollectResolvableColumns(*lambda.RightMutable(), written, lambda_params,
                               result);
      lambda_params.pop_back();
      return;
    }
    default:
      break;
  }
  ParsedExpressionIterator::EnumerateChildren(
    expr, [&](ParsedExpression& child) {
      CollectResolvableColumns(child, written, lambda_params, result);
    });
}

optional_idx ExpressionBinder::ResolveAggregateOwner(
  FunctionExpression& aggregate, idx_t start) {
  std::vector<std::reference_wrapper<ColumnRefExpression>> columns;
  std::vector<identifier_set_t> lambda_params;
  const auto collect = [&](ParsedExpression& expr) {
    CollectResolvableColumns(expr, binder.global_binder_state->macro_parameters,
                             lambda_params, columns);
  };
  for (auto& child : aggregate.GetArgumentsMutable()) {
    collect(*child.GetExpressionMutable());
  }
  if (aggregate.Filter()) {
    collect(*aggregate.FilterMutable());
  }
  if (aggregate.OrderBy()) {
    for (auto& order : aggregate.OrderByMutable()->orders) {
      collect(*order.expression);
    }
  }
  const auto scopes = SearchOrder(start);
  auto owner = start;
  bool found = false;
  if (const auto* counted = Binder::CountedRelation(aggregate)) {
    const QualifiedName relation{*counted};
    const auto level = absl::c_find_if(scopes, [&](idx_t depth) {
      return ScopeAt(depth).binder.bind_context.GetBinding(relation);
    });
    if (level != scopes.end()) {
      owner = *level;
      found = true;
    }
  }
  for (auto& colref : columns) {
    auto resolution = ResolveColumn(colref.get(), scopes, false);
    if (!resolution.found) {
      // an alias or a column that does not resolve at all - it says nothing
      // about ownership, and the scope we settle on reports the error
      continue;
    }
    if (!found || resolution.depth < owner) {
      owner = resolution.depth;
      found = true;
    }
  }
  return found ? optional_idx(owner) : optional_idx();
}

optional_idx ExpressionBinder::ResolveOuterGroup(
  std::vector<std::reference_wrapper<ParsedExpression>>& expressions,
  idx_t start) {
  for (idx_t depth = start; depth <= binder.ScopesOfBody().size(); depth++) {
    bool all_match = true;
    for (auto& expr : expressions) {
      if (!ScopeAt(depth).MatchesGroup(expr.get())) {
        all_match = false;
        break;
      }
    }
    if (all_match) {
      return depth;
    }
  }
  return optional_idx();
}

}  // namespace duckdb
