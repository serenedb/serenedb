#include "iresearch/planner/expression_binder.hpp"

#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/lambda_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/column_qualifier.hpp"

#include <absl/strings/str_split.h>

namespace duckdb {

idx_t ExpressionBinder::ScopeCount() const {
	return binder.GetEnclosingScopes().size() + 1;
}

ExpressionBinder &ExpressionBinder::ScopeAt(idx_t depth) {
	D_ASSERT(depth < ScopeCount());
	if (depth == 0) {
		return *this;
	}
	// the enclosing scopes are stored outermost first, so the index is counted from the back
	auto &enclosing = binder.GetEnclosingScopes();
	return enclosing[enclosing.size() - depth];
}

static QueryLocation ExtractLocation(const irs::containers::NodeHashMap<std::string, std::string> &info) {
	auto pos_entry = info.find("position");
	if (pos_entry == info.end()) {
		return QueryLocation();
	}
	uint64_t start;
	if (!TryCast::Operation<string_t, uint64_t>(string_t(pos_entry->second), start)) {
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

static bool CombineMissingColumns(ErrorData &current, ErrorData new_error) {
	auto &current_info = current.ExtraInfo();
	auto &new_info = new_error.ExtraInfo();
	auto current_entry = current_info.find("error_subtype");
	auto new_entry = new_info.find("error_subtype");
	if (current_entry == current_info.end() || new_entry == new_info.end()) {
		// no subtype info in either expression
		return false;
	}
	if (current_entry->second != "COLUMN_NOT_FOUND" || new_entry->second != "COLUMN_NOT_FOUND") {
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
	const auto &column_name = current_entry->second;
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
	std::vector<std::string_view> current_candidates = absl::StrSplit(current_entry->second, ',', absl::SkipEmpty());
	if (current_candidates.empty()) {
		current_candidates.emplace_back(current_entry->second);
	}
	std::vector<std::string_view> new_candidates = absl::StrSplit(new_entry->second, ',', absl::SkipEmpty());
	if (new_candidates.empty()) {
		new_candidates.emplace_back(new_entry->second);
	}
	current_candidates.insert(current_candidates.end(), new_candidates.begin(), new_candidates.end());

	// run the similarity ranking on both sets of candidates
	irs::containers::NodeHashSet<std::string_view> candidates;
	std::vector<std::pair<std::string, double>> scores;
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
		scores.emplace_back(candidate, StringUtil::SimilarityRating(candidate_column, column_name));
	}
	// get a new top-n
	auto top_candidates = StringUtil::TopNStrings(scores);
	// get query location (prefer the current error's location, fall back to the new error's)
	auto location = ExtractLocation(current_info);
	if (!location.IsValid()) {
		location = ExtractLocation(new_info);
	}
	QueryErrorContext context(location);
	// generate a new (combined) error
	current = BinderException::ColumnNotFound(Identifier(column_name), StringsToIdentifiers(top_candidates), context);
	return true;
}

void ExpressionBinder::CombineErrors(ErrorData &current, ErrorData new_error) {
	// try to combine missing column exceptions in order to pick the most relevant one
	if (CombineMissingColumns(current, new_error)) {
		// keep the old info
		return;
	}

	// override the error with the new one
	// FIXME: the outermost scope searched always wins here, which can bury a more specific error from
	// the scope the reference was actually written in - e.g. HAVING's "must appear in the GROUP BY
	// clause" is replaced by an enclosing scope's "table not found". Preserving the innermost error
	// unless the outer one is strictly more specific would read better, but it changes many existing
	// error messages, so it is left as is here.
	current = std::move(new_error);
}

ColumnResolution ExpressionBinder::ResolveColumn(ColumnRefExpression &colref, idx_t start, NameCase rule,
                                                 bool report_errors) {
	ColumnResolution result;
	if (rule == NameCase::Any && colref.IsQualified()) {
		result = ResolveColumn(colref, start, NameCase::Exact, false);
		if (result.found) {
			return result;
		}
	}
	const auto macro_parameter = colref.MacroParameter();
	optional_ptr<const ExpressionBinder> caller;
	if (macro_parameter.IsValid()) {
		caller = binder.global_binder_state->macro_parameters[macro_parameter.GetIndex()].caller;
	}
	for (idx_t depth = start; depth < ScopeCount(); depth++) {
		auto &scope = ScopeAt(depth);
		if (macro_parameter.IsValid() && &scope == caller.get()) {
			break;
		}
		auto qualifier = scope.CreateColumnQualifier();
		qualifier->report_errors = report_errors;
		ErrorData error;
		for (const auto pass : NamePasses(rule)) {
			if (!macro_parameter.IsValid() && scope.ClaimsAlias(colref, pass)) {
				// the scope has a select-list alias of this name: it owns the reference even though
				// qualification cannot produce a replacement for it
				result.found = true;
				result.depth = depth;
				return result;
			}
			auto qualified = qualifier->QualifyColumnName(colref, pass, error);
			if (qualified) {
				result.found = true;
				result.depth = depth;
				result.qualified = std::move(qualified);
				return result;
			}
			if (!macro_parameter.IsValid() && scope.MatchesGroup(colref, pass)) {
				// the name is one of this scope's groups by alias, which qualification cannot see
				result.found = true;
				result.depth = depth;
				return result;
			}
		}
		if (depth == start) {
			result.error = std::move(error);
		} else {
			CombineErrors(result.error, std::move(error));
		}
	}
	return result;
}

ColumnResolution ExpressionBinder::ResolveMacroParameter(ColumnRefExpression &colref) {
	return ResolveColumn(colref, 0, NameCase::Any, false);
}

std::unique_ptr<ParsedExpression> ExpressionBinder::MacroParameterArgument(const ColumnRefExpression &colref) {
	auto &parameter = binder.global_binder_state->macro_parameters[colref.MacroParameter().GetIndex()];
	auto result = parameter.argument->Copy();
	auto &names = colref.ColumnNames();
	for (idx_t i = parameter.names; i < names.size(); i++) {
		result = CreateStructExtract(std::move(result), names[i]);
	}
	result->SetAlias(colref.GetAlias());
	result->SetNamedParameter(colref.IsNamedParameter());
	return result;
}

namespace {

struct ResolvableColumn {
	std::reference_wrapper<ColumnRefExpression> colref;
	NameCase rule;
};

} // namespace

//! Collect the column references that decide which scope owns an expression. Subqueries are skipped:
//! they bind in a chain of their own, so a column inside one says nothing about this expression.
//! Lambda parameters are skipped for the same reason: they are bound by the lambda rather than by any
//! scope, so a parameter that happens to share a name with an outer column must not pull the
//! expression out to that scope. The parameter names are read exactly as `ColumnQualifier` reads them,
//! so the resolver sees the same names a real bind would.
static void CollectResolvableColumns(ParsedExpression &expr, std::vector<identifier_set_t> &lambda_params,
                                     std::vector<ResolvableColumn> &result) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::SUBQUERY:
		return;
	case ExpressionClass::COLUMN_REF: {
		auto &col_ref = expr.Cast<ColumnRefExpression>();
		// a lambda parameter is always a bare name, so a qualified reference is a column even when its
		// last component happens to match one - `t.x` inside `lambda x: ...` names the table's column
		if (col_ref.IsQualified()) {
			if (!col_ref.IsMacroArgument()) {
				result.emplace_back(col_ref, NameCase::Any);
			}
			return;
		}
		if (!LambdaExpression::IsLambdaParameter(lambda_params, col_ref.GetName(), NameCase::Exact)) {
			const bool parameter =
			    LambdaExpression::IsLambdaParameter(lambda_params, col_ref.GetName(), NameCase::Any);
			result.emplace_back(col_ref, parameter ? NameCase::Exact : NameCase::Any);
		}
		return;
	}
	case ExpressionClass::LAMBDA: {
		auto &lambda = expr.Cast<LambdaExpression>();
		std::string error_message;
		auto parameters = lambda.ExtractColumnRefExpressions(error_message);
		if (!error_message.empty()) {
			// the LHS is not a parameter list, so this is the JSON arrow operator: both sides are
			// ordinary expressions and nothing is bound by the lambda
			CollectResolvableColumns(*lambda.LeftMutable(), lambda_params, result);
			CollectResolvableColumns(*lambda.RightMutable(), lambda_params, result);
			return;
		}
		lambda_params.emplace_back();
		for (auto &parameter : parameters) {
			lambda_params.back().emplace(parameter.get().Cast<ColumnRefExpression>().GetName());
		}
		// only the body can reference anything outside the lambda
		CollectResolvableColumns(*lambda.RightMutable(), lambda_params, result);
		lambda_params.pop_back();
		return;
	}
	default:
		break;
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](ParsedExpression &child) { CollectResolvableColumns(child, lambda_params, result); });
}

optional_idx ExpressionBinder::ResolveAggregateOwner(FunctionExpression &aggregate, idx_t start) {
	std::vector<ResolvableColumn> columns;
	std::vector<identifier_set_t> lambda_params;
	for (auto &child : aggregate.GetArgumentsMutable()) {
		CollectResolvableColumns(*child.GetExpressionMutable(), lambda_params, columns);
	}
	if (aggregate.Filter()) {
		CollectResolvableColumns(*aggregate.FilterMutable(), lambda_params, columns);
	}
	if (aggregate.OrderBy()) {
		for (auto &order : aggregate.OrderByMutable()->orders) {
			CollectResolvableColumns(*order.expression, lambda_params, columns);
		}
	}
	auto owner = start;
	bool found = false;
	for (auto &[colref, rule] : columns) {
		auto resolution = ResolveColumn(colref, start, rule, false);
		if (!resolution.found) {
			// an alias or a column that does not resolve at all - it says nothing about ownership,
			// and the scope we settle on reports the error
			continue;
		}
		if (!found || resolution.depth < owner) {
			owner = resolution.depth;
			found = true;
		}
	}
	return found ? optional_idx(owner) : optional_idx();
}

optional_idx ExpressionBinder::ResolveOuterGroup(std::vector<std::reference_wrapper<ParsedExpression>> &expressions, idx_t start) {
	for (idx_t depth = start; depth < ScopeCount(); depth++) {
		bool all_match = true;
		for (auto &expr : expressions) {
			if (!ScopeAt(depth).MatchesGroup(expr.get(), NameCase::Any)) {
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

} // namespace duckdb
