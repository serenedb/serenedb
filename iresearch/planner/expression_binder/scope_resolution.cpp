////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <absl/strings/str_split.h>

#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/lambda_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/column_qualifier.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/string_distance.hpp"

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

static QueryLocation ExtractLocation(
  const irs::containers::NodeHashMap<std::string, std::string>& info) {
  auto pos_entry = info.find("position");
  if (pos_entry == info.end()) {
    return QueryLocation();
  }
  uint64_t start;
  if (!TryCast::Operation<string_t, uint64_t>(string_t(pos_entry->second),
                                              start)) {
    return QueryLocation();
  }
  uint64_t length = 0;
  auto location_entry = info.find("location");
  if (location_entry != info.end()) {
    // value is formatted as "[start,length]"
    auto comma = location_entry->second.find(',');
    if (comma != std::string::npos) {
      auto len_str = location_entry->second.substr(comma + 1);
      if (!len_str.empty() && len_str.back() == ']') {
        len_str.pop_back();
      }
      TryCast::Operation<string_t, uint64_t>(string_t(len_str), length);
    }
  }
  return QueryLocation(start, length);
}

static bool CombineMissingColumns(ErrorData& current, ErrorData new_error) {
  auto& current_info = current.ExtraInfo();
  auto& new_info = new_error.ExtraInfo();
  auto current_entry = current_info.find("error_subtype");
  auto new_entry = new_info.find("error_subtype");
  if (current_entry == current_info.end() || new_entry == new_info.end()) {
    // no subtype info in either expression
    return false;
  }
  if (current_entry->second != "COLUMN_NOT_FOUND" ||
      new_entry->second != "COLUMN_NOT_FOUND") {
    // either info is not a `COLUMN_NOT_FOUND`
    return false;
  }
  current_entry = current_info.find("name");
  new_entry = new_info.find("name");
  if (current_entry == current_info.end() || new_entry == new_info.end()) {
    // no candidate info in either column
    return false;
  }
  if (current_entry->second != new_entry->second) {
    // error does not concern the same name/column
    return false;
  }
  const auto& column_name = current_entry->second;
  current_entry = current_info.find("candidates");
  new_entry = new_info.find("candidates");
  if (current_entry == current_info.end()) {
    // no current candidates - use new candidates
    current = std::move(new_error);
    return true;
  }
  if (new_entry == new_info.end()) {
    // no new candidates - use current candidates
    return true;
  }
  // both errors have candidates - combine the candidates
  std::vector<std::string_view> current_candidates =
    absl::StrSplit(current_entry->second, ',', absl::SkipEmpty());
  if (current_candidates.empty()) {
    current_candidates.emplace_back(current_entry->second);
  }
  std::vector<std::string_view> new_candidates =
    absl::StrSplit(new_entry->second, ',', absl::SkipEmpty());
  if (new_candidates.empty()) {
    new_candidates.emplace_back(new_entry->second);
  }
  current_candidates.insert(current_candidates.end(), new_candidates.begin(),
                            new_candidates.end());

  // run the similarity ranking on both sets of candidates
  irs::containers::NodeHashSet<std::string_view> candidates;
  std::vector<std::pair<std::string, double>> scores;
  double best = 0;
  for (auto candidate : current_candidates) {
    if (!candidates.insert(candidate).second) {
      // already found
      continue;
    }
    // split by "." since the candidates might be in the form "table.column"
    auto candidate_column = candidate;
    for (auto part : absl::StrSplit(candidate, '.', absl::SkipEmpty())) {
      candidate_column = part;
    }
    const double cutoff = std::min(best, StringUtil::kSimilarityThreshold);
    const double similarity = irs::JaroSimilarity(
      irs::JaroMetric::JaroWinkler, irs::TextUnit::Character, candidate_column,
      column_name, cutoff);
    if (similarity >= cutoff) {
      scores.emplace_back(candidate, similarity);
      best = std::max(best, similarity);
    }
  }
  // get a new top-n
  auto top_candidates = StringUtil::TopNStrings(std::move(scores));
  // get query location (prefer the current error's location, fall back to the
  // new error's)
  auto location = ExtractLocation(current_info);
  if (!location.IsValid()) {
    location = ExtractLocation(new_info);
  }
  QueryErrorContext context(location);
  // generate a new (combined) error
  current = BinderException::ColumnNotFound(
    Identifier(column_name), StringsToIdentifiers(top_candidates), context);
  return true;
}

void ExpressionBinder::CombineErrors(ErrorData& current, ErrorData new_error) {
  if (!new_error.HasError()) {
    return;
  }
  // try to combine missing column exceptions in order to pick the most relevant
  // one
  if (CombineMissingColumns(current, new_error)) {
    // keep the old info
    return;
  }

  // override the error with the new one
  // FIXME: the outermost scope searched always wins here, which can bury a more
  // specific error from the scope the reference was actually written in - e.g.
  // HAVING's "must appear in the GROUP BY clause" is replaced by an enclosing
  // scope's "table not found". Preserving the innermost error unless the outer
  // one is strictly more specific would read better, but it changes many
  // existing error messages, so it is left as is here.
  current = std::move(new_error);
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
    if (!is_parameter && scope.ClaimsAlias(colref)) {
      // the scope has a select-list alias of this name: it owns the reference
      // even though qualification cannot produce a replacement for it
      result.found = true;
      result.depth = depth;
      return result;
    }
    auto qualifier = scope.CreateColumnQualifier();
    qualifier->report_errors = report_errors;
    ErrorData error;
    auto qualified = qualifier->QualifyColumnName(colref, error);
    if (qualified) {
      result.found = true;
      result.depth = depth;
      result.qualified = std::move(qualified);
      return result;
    }
    if (!is_parameter && scope.MatchesGroup(colref)) {
      // the name is one of this scope's groups by alias, which qualification
      // cannot see
      result.found = true;
      result.depth = depth;
      return result;
    }
    if (place == 0) {
      result.error = std::move(error);
    } else {
      CombineErrors(result.error, std::move(error));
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
