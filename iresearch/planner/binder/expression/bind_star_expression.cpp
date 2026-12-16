#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/table_binding.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/planner/expression_binder/table_function_binder.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/scalar/regexp.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/lambda_expression.hpp"
#include "iresearch/parser/expression/case_expression.hpp"
#include "iresearch/parser/expression/conjunction_expression.hpp"
#include "iresearch/parser/expression/window_expression.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

std::string GetColumnsStringValue(ParsedExpression &expr) {
	if (expr.GetExpressionType() == ExpressionType::COLUMN_REF) {
		auto &colref = expr.Cast<ColumnRefExpression>();
		return colref.GetColumnName().GetIdentifierName();
	} else {
		return expr.ToString();
	}
}

static const std::vector<FunctionArgument> &GetFunctionArguments(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::WINDOW) {
		return expr.Cast<WindowExpression>().GetArguments();
	}
	return expr.Cast<FunctionExpression>().GetArguments();
}

static std::vector<FunctionArgument> &GetFunctionArgumentsMutable(ParsedExpression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::WINDOW) {
		return expr.Cast<WindowExpression>().GetArgumentsMutable();
	}
	return expr.Cast<FunctionExpression>().GetArgumentsMutable();
}

StarExpressionType Binder::FindStarExpression(std::unique_ptr<ParsedExpression> &expr, StarExpression **star, bool is_root,
                                              bool in_columns) {
	StarExpressionType has_star = StarExpressionType::NONE;
	if (expr->GetExpressionType() == ExpressionType::OPERATOR_UNPACK) {
		auto &operator_expr = expr->Cast<OperatorExpression>();
		auto res = FindStarExpression(operator_expr.GetChildrenMutable()[0], star, is_root, in_columns);
		if (res != StarExpressionType::STAR && res != StarExpressionType::COLUMNS) {
			THROW_SQL_ERROR(
			    ERR_CODE(ERRCODE_SYNTAX_ERROR),
			    ERR_MSG("UNPACK can only be used in combination with a STAR (*) expression or COLUMNS expression"));
		}
		return StarExpressionType::UNPACKED;
	}
	if (expr->GetExpressionClass() == ExpressionClass::STAR) {
		auto &current_star = expr->Cast<StarExpression>();
		if (current_star.Expression() && !current_star.IsColumns()) {
			return StarExpressionType::NONE;
		}
		if (StarExpression::IsStar(*expr)) {
			if (is_root) {
				D_ASSERT(!in_columns);
				// At the root level
				*star = &current_star;
				return StarExpressionType::STAR;
			}

			if (!in_columns) {
				// '*' can only appear inside COLUMNS or at the root level
				THROW_SQL_ERROR(
				    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				    ERR_MSG("STAR expression is only allowed as the root element of an expression. Use COLUMNS(*) instead."));
			}

			if (!current_star.ReplaceList().empty()) {
				// '*' inside COLUMNS can not have a REPLACE list
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				                ERR_MSG("STAR expression with REPLACE list is only allowed as the root element of COLUMNS"));
			}
			if (!current_star.RenameList().empty()) {
				// '*' inside COLUMNS can not have a REPLACE list
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				                ERR_MSG("STAR expression with RENAME list is only allowed as the root element of COLUMNS"));
			}

			// '*' expression inside a COLUMNS - convert to a constant list of strings (column names)
			std::vector<std::unique_ptr<ParsedExpression>> star_list;
			bind_context.GenerateAllColumnExpressions(current_star, star_list);

			std::vector<Value> values;
			values.reserve(star_list.size());
			for (auto &element : star_list) {
				values.emplace_back(GetColumnsStringValue(*element));
			}
			D_ASSERT(!values.empty());
			expr = ConstantExpression::FromValue(Value::LIST(LogicalType::VARCHAR, values));
			return StarExpressionType::STAR;
		}
		if (in_columns) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("COLUMNS expression is not allowed inside another COLUMNS expression"));
		}
		in_columns = true;

		if (*star) {
			// we can have multiple
			if (!(*star)->Equals(current_star)) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				                ERR_MSG("Multiple different STAR/COLUMNS in the same expression are not supported"),
				                CURSOR_POS(expr->GetQueryLocation()));
			}
			return StarExpressionType::STAR;
		}
		*star = &current_star;
		has_star = StarExpressionType::STAR;
	}
	// the star of COUNT(tbl.*) is rewritten when the aggregate is bound
	optional_ptr<const ParsedExpression> count_star;
	if (IsQualifiedCountStar(*expr)) {
		count_star = &GetFunctionArguments(*expr)[0].GetExpression();
	}
	ParsedExpressionIterator::EnumerateChildren(*expr, [&](std::unique_ptr<ParsedExpression> &child_expr) {
		if (child_expr.get() == count_star.get()) {
			return;
		}
		auto res = FindStarExpression(child_expr, star, false, in_columns);
		if (res != StarExpressionType::NONE) {
			has_star = res;
		}
	});
	return has_star;
}

void Binder::ReplaceStarExpression(std::unique_ptr<ParsedExpression> &expr, std::unique_ptr<ParsedExpression> &replacement) {
	D_ASSERT(expr);
	if (StarExpression::IsColumns(*expr) || StarExpression::IsStar(*expr)) {
		D_ASSERT(replacement);
		auto alias = expr->GetAlias();
		expr = replacement->Copy();
		if (!alias.empty()) {
			expr->SetAlias(std::move(alias));
		}
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(
	    *expr, [&](std::unique_ptr<ParsedExpression> &child_expr) { ReplaceStarExpression(child_expr, replacement); });
}

std::string Binder::ReplaceColumnsAlias(std::string_view alias, const std::string &column_name,
                                   optional_ptr<duckdb_re2::RE2> regex) {
	std::string result;
	result.reserve(alias.size());
	for (idx_t c = 0; c < alias.size(); c++) {
		if (alias[c] == '\\') {
			c++;
			if (c >= alias.size()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_ESCAPE_SEQUENCE),
				                ERR_MSG("Unterminated backslash in COLUMNS(*) \"", alias,
				                        "\" alias. Backslashes must either be escaped or followed by a number"));
			}
			if (alias[c] == '\\') {
				result += "\\";
				continue;
			}
			if (alias[c] < '0' || alias[c] > '9') {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_ESCAPE_SEQUENCE),
				                ERR_MSG("Invalid backslash code in COLUMNS(*) \"", alias,
				                        "\" alias. Backslashes must either be escaped or followed by a number"));
			}
			if (alias[c] == '0') {
				result += column_name;
			} else if (!regex) {
				THROW_SQL_ERROR(
				    ERR_CODE(ERRCODE_INVALID_ESCAPE_SEQUENCE),
				    ERR_MSG("Only the backslash escape code \\0 can be used when no regex is supplied to COLUMNS(*)"));
			} else {
				std::string extracted;
				RE2::Extract(column_name, *regex, alias.substr(c - 1, 2), &extracted);
				result += extracted;
			}
		} else {
			result += alias[c];
		}
	}
	return result;
}

void TryTransformStarLike(std::unique_ptr<ParsedExpression> &root) {
	// detect "* LIKE [literal]" and similar expressions
	bool inverse = root->GetExpressionType() == ExpressionType::OPERATOR_NOT;
	auto &expr = inverse ? root->Cast<OperatorExpression>().GetChildrenMutable()[0] : root;
	if (!expr) {
		return;
	}
	if (expr->GetExpressionClass() != ExpressionClass::FUNCTION) {
		return;
	}
	auto &function = expr->Cast<FunctionExpression>();
	if (function.GetArguments().size() < 2 || function.GetArguments().size() > 3) {
		return;
	}
	auto &left = function.GetArgumentsMutable()[0];
	// expression must have a star on the LHS, and a literal on the RHS
	if (left.GetExpression().GetExpressionClass() != ExpressionClass::STAR) {
		return;
	}
	auto &star = left.GetExpressionMutable()->Cast<StarExpression>();
	if (star.IsColumns()) {
		// COLUMNS(*) has different semantics
		return;
	}
	static const case_insensitive_set_view_t supported_ops {"~~",
	                                                        "!~~",
	                                                        "~~~",
	                                                        "!~~~",
	                                                        "~~*",
	                                                        "!~~*",
	                                                        "regexp_full_match",
	                                                        "regexp_matches",
	                                                        "not_like_escape",
	                                                        "ilike_escape",
	                                                        "not_ilike_escape",
	                                                        "like_escape"};
	if (supported_ops.count(function.FunctionName().GetIdentifierName()) == 0) {
		// unsupported op for * expression
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Function ", SQLQuotedIdentifier::ToString(function.FunctionName()),
		                        " cannot be applied to a star expression"),
		                CURSOR_POS(root->GetQueryLocation()));
	}
	auto &right = function.GetArgumentsMutable()[1];
	// `* SIMILAR TO '[regex]'` filters column names by regex (it becomes COLUMNS('[regex]') below), so it
	// is not the SQL SIMILAR TO predicate the parser translates through similar_to_escape. Undo that
	// translation here to keep the pattern a regex -- and a constant.
	if (right.GetExpression().GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto &pattern_function = right.GetExpressionMutable()->Cast<FunctionExpression>();
		if (pattern_function.FunctionName() == "similar_to_escape" && pattern_function.GetArguments().size() == 1 &&
		    pattern_function.GetArguments()[0].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT) {
			right = std::move(pattern_function.GetArgumentsMutable()[0]);
		}
	}
	if (right.GetExpression().GetExpressionClass() != ExpressionClass::CONSTANT) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
		                ERR_MSG("Pattern applied to a star expression must be a constant"),
		                CURSOR_POS(root->GetQueryLocation()));
	}
	if (!star.RenameList().empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("Rename list cannot be combined with a filtering operation"),
		                CURSOR_POS(root->GetQueryLocation()));
	}
	if (!star.ReplaceList().empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("Replace list cannot be combined with a filtering operation"),
		                CURSOR_POS(root->GetQueryLocation()));
	}
	auto original_alias = root->GetAlias();
	auto star_expr = std::move(left);
	std::unique_ptr<ParsedExpression> child_expr;
	if (!inverse && function.FunctionName() == "regexp_full_match" && function.GetArguments().size() == 2 &&
	    star.ExcludeList().empty()) {
		// * SIMILAR TO '[regex]' is equivalent to COLUMNS('[regex]') so we can just move the expression directly
		child_expr = std::move(right.GetExpressionMutable());
	} else {
		// for other expressions -> generate a columns expression
		// "* LIKE '%literal%'
		// -> COLUMNS(list_filter(*, x -> x LIKE '%literal%'))
		std::vector<std::string> named_parameters;
		named_parameters.push_back("__lambda_col");
		function.GetArgumentsMutable()[0] = FunctionArgument(std::make_unique<ColumnRefExpression>("__lambda_col"));
		function.GetArgumentsMutable()[1] = std::move(right);

		std::unique_ptr<ParsedExpression> lambda_body = std::move(expr);
		if (inverse) {
			std::vector<std::unique_ptr<ParsedExpression>> root_children;
			root_children.push_back(std::move(lambda_body));
			lambda_body = std::make_unique<OperatorExpression>(ExpressionType::OPERATOR_NOT, std::move(root_children));
		}
		auto lambda = std::make_unique<LambdaExpression>(std::move(named_parameters), std::move(lambda_body));

		std::vector<std::unique_ptr<ParsedExpression>> filter_children;
		filter_children.push_back(std::move(star_expr.GetExpressionMutable()));
		filter_children.push_back(std::move(lambda));
		child_expr = std::make_unique<FunctionExpression>("list_filter", std::move(filter_children));
	}

	auto columns_expr = std::make_unique<StarExpression>(star.RelationName());
	columns_expr->IsColumnsMutable() = true;
	columns_expr->ExpressionMutable() = std::move(child_expr);
	columns_expr->SetAlias(std::move(original_alias));
	root = std::move(columns_expr);
}

optional_ptr<ParsedExpression> Binder::GetResolvedColumnExpression(ParsedExpression &root_expr) {
	optional_ptr<ParsedExpression> expr = &root_expr;
	while (expr) {
		if (expr->GetExpressionType() == ExpressionType::COLUMN_REF) {
			break;
		}
		if (expr->GetExpressionType() == ExpressionType::OPERATOR_COALESCE) {
			expr = expr->Cast<OperatorExpression>().GetChildrenMutable()[0].get();
		} else {
			// unknown expression
			return nullptr;
		}
	}
	return expr;
}

static bool IsQualifiedStar(const ParsedExpression &expr) {
	if (!StarExpression::IsStar(expr)) {
		return false;
	}
	auto &star = expr.Cast<StarExpression>();
	if (star.RelationName().empty()) {
		return false;
	}
	if (!star.ExcludeList().empty()) {
		return false;
	}
	if (!star.ReplaceList().empty()) {
		return false;
	}
	if (!star.RenameList().empty()) {
		return false;
	}
	return true;
}

static bool IsCount(const Identifier &function_name, bool distinct) {
	return function_name == "count" && !distinct;
}

bool Binder::IsQualifiedCountStar(const ParsedExpression &expr) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::FUNCTION: {
		auto &function = expr.Cast<FunctionExpression>();
		if (!IsCount(function.FunctionName(), function.Distinct())) {
			return false;
		}
		break;
	}
	case ExpressionClass::WINDOW: {
		auto &window = expr.Cast<WindowExpression>();
		if (!IsCount(window.FunctionName(), window.Distinct())) {
			return false;
		}
		break;
	}
	default:
		return false;
	}
	auto &arguments = GetFunctionArguments(expr);
	return arguments.size() == 1 && IsQualifiedStar(arguments[0].GetExpression());
}

//! CASE WHEN col1 IS NOT NULL OR ... OR coln IS NOT NULL THEN 1 END
static std::unique_ptr<ParsedExpression> AnyColumnNotNull(std::vector<std::unique_ptr<ParsedExpression>> columns) {
	std::vector<std::unique_ptr<ParsedExpression>> checks;
	for (auto &column : columns) {
		checks.push_back(std::make_unique<OperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, std::move(column)));
	}
	auto case_expr = std::make_unique<CaseExpression>();
	CaseCheck case_check;
	case_check.when_expr = std::make_unique<ConjunctionExpression>(ExpressionType::CONJUNCTION_OR, std::move(checks));
	case_check.then_expr = ConstantExpression::FromValue(Value::BIGINT(1));
	case_expr->CaseChecksMutable().push_back(std::move(case_check));
	case_expr->ElseMutable() = ConstantExpression::FromValue(Value());
	return std::move(case_expr);
}

static std::unique_ptr<ParsedExpression> GetRowIdColumn(Binding &binding) {
	if (binding.GetBindingType() != BindingType::TABLE) {
		return nullptr;
	}
	auto &table_binding = binding.Cast<TableBinding>();
	auto row_id = table_binding.RowIdColumn();
	if (!row_id.IsValid()) {
		return nullptr;
	}
	auto entry = table_binding.virtual_columns.find(row_id.GetIndex());
	if (entry == table_binding.virtual_columns.end()) {
		return nullptr;
	}
	column_t column_index;
	if (!binding.TryGetBindingIndex(entry->second.name, column_index) || column_index != row_id.GetIndex()) {
		// the row id is shadowed by a regular column
		return nullptr;
	}
	return std::make_unique<ColumnRefExpression>(entry->second.name, binding.GetBindingAlias());
}

//! Returns the argument that COUNT(tbl.*) counts, or nullptr if every row of tbl is counted
static std::unique_ptr<ParsedExpression> GetCountStarArgument(StarExpression &star, BindContext &bind_context) {
	if (bind_context.GetBindingsList().empty()) {
		// nothing to resolve the relation against (e.g. when verifying a macro definition)
		return nullptr;
	}
	ErrorData error;
	auto binding = bind_context.GetBinding(star.RelationName(), error, star.GetQueryLocation());
	if (binding) {
		if (!binding->IsNullExtended()) {
			return nullptr;
		}
		auto row_id = GetRowIdColumn(*binding);
		if (row_id) {
			// the row id is only NULL for NULL-extended rows
			return row_id;
		}
		// without a row id, a row in which all columns are NULL is indistinguishable from a NULL-extended row
		std::vector<std::unique_ptr<ParsedExpression>> columns;
		bind_context.GenerateAllColumnExpressions(star, columns);
		return AnyColumnNotNull(std::move(columns));
	}
	// struct.*
	auto struct_binding = bind_context.GetMatchingBinding(star.RelationName(), star);
	if (!struct_binding) {
		error.Throw();
	}
	if (!struct_binding->IsNullExtended()) {
		return nullptr;
	}
	return std::make_unique<ColumnRefExpression>(star.RelationName(), struct_binding->GetBindingAlias());
}

//! COUNT(tbl.*) counts every row of tbl, except for the rows that an outer join NULL-extended
std::unique_ptr<ParsedExpression> Binder::TryRewriteQualifiedCountStar(const ParsedExpression &expr) {
	if (!IsQualifiedCountStar(expr)) {
		return nullptr;
	}
	auto result = expr.Copy();
	if (result->GetAlias().empty()) {
		// the rewrite is an implementation detail - keep the original expression as the name
		result->SetAlias(Identifier(expr.ToString()));
	}
	auto &arguments = GetFunctionArgumentsMutable(*result);
	auto &star = arguments[0].GetExpressionMutable()->Cast<StarExpression>();
	auto count_argument = GetCountStarArgument(star, bind_context);
	if (count_argument) {
		arguments[0] = FunctionArgument(std::move(count_argument));
	} else {
		arguments.clear();
	}
	return result;
}

void Binder::ExpandStarExpression(std::unique_ptr<ParsedExpression> expr,
                                  std::vector<std::unique_ptr<ParsedExpression>> &new_select_list) {
	TryTransformStarLike(expr);

	StarExpression *star = nullptr;

	//! Check the current 'expr' to find out if it contains a star-expression
	//! that needs to be expanded
	auto star_type = FindStarExpression(expr, &star, true, false);
	if (star_type == StarExpressionType::NONE) {
		// no star expression: add it as-is
		D_ASSERT(!star);
		new_select_list.push_back(std::move(expr));
		return;
	}
	D_ASSERT(star);
	std::vector<std::unique_ptr<ParsedExpression>> star_list;
	//! Expand the star that we found into a new list of expressions
	bind_context.GenerateAllColumnExpressions(*star, star_list);

	std::unique_ptr<duckdb_re2::RE2> regex;
	if (star->Expression()) {
		// COLUMNS with an expression
		// two options:
		// VARCHAR parameter <- this is a regular expression
		// LIST of VARCHAR parameters <- this is a set of columns
		TableFunctionBinder binder(*this, context);
		auto child = star->Expression()->Copy();
		auto result = binder.Bind(child);
		if (!result->IsFoldable()) {
			// cannot resolve parameters here
			if (star->Expression()->HasParameter()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDETERMINATE_DATATYPE), ERR_MSG("Parameter types could not be resolved"));
			} else {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE), ERR_MSG("Unsupported expression in COLUMNS"));
			}
		}
		auto val = ExpressionExecutor::EvaluateScalar(context, *result);
		if (val.type().id() == LogicalTypeId::VARCHAR) {
			// regex
			if (val.IsNull()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				                ERR_MSG("COLUMNS does not support NULL as regex argument"));
			}
			auto &regex_str = StringValue::Get(val);
			duckdb_re2::RE2::Options options;
			options.set_thread_safe(false);
			regex = std::make_unique<duckdb_re2::RE2>(regex_str, options);
			if (!regex->ok()) {
				regexp_util::ThrowPatternError(*regex);
			}
			std::vector<std::unique_ptr<ParsedExpression>> new_list;
			for (auto &expanded_expr : star_list) {
				auto child_expr = GetResolvedColumnExpression(*expanded_expr);
				if (!child_expr) {
					continue;
				}
				auto &colref = child_expr->Cast<ColumnRefExpression>();
				if (!RE2::PartialMatch(colref.GetColumnName().GetIdentifierName(), *regex)) {
					continue;
				}
				new_list.push_back(std::move(expanded_expr));
			}
			if (new_list.empty()) {
				std::vector<std::string> candidates;
				for (auto &expanded_expr : star_list) {
					auto child_expr = GetResolvedColumnExpression(*expanded_expr);
					if (!child_expr) {
						continue;
					}
					auto &colref = child_expr->Cast<ColumnRefExpression>();
					candidates.emplace_back(colref.GetColumnName());
				}
				const auto candidate_message =
				    candidates.empty() ? std::string()
				                       : StringUtil::CandidatesErrorMessage(candidates, regex_str, "Did you mean");
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
				                ERR_MSG("No matching columns found that match regex \"", regex_str, "\"",
				                        candidates.empty() ? "" : "\n", candidate_message),
				                CURSOR_POS(star->GetQueryLocation()));
			}
			star_list = std::move(new_list);
		} else if (val.type().id() == LogicalTypeId::LIST &&
		           ListType::GetChildType(val.type()).id() == LogicalTypeId::VARCHAR) {
			// list of varchar columns
			if (val.IsNull() || ListValue::GetChildren(val).empty()) {
				THROW_SQL_ERROR(
				    ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
				    ERR_MSG("Star expression \"", star->ToString(), "\" resulted in an empty set of columns"),
				    CURSOR_POS(star->GetQueryLocation()));
			}
			auto &children = ListValue::GetChildren(val);
			std::vector<std::unique_ptr<ParsedExpression>> new_list;
			// scan the list for all selected columns and construct a lookup table
			case_insensitive_map_t<bool> selected_set;
			for (auto &child : children) {
				if (child.IsNull()) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
					                ERR_MSG("Columns expression does not support NULL input parameters"),
					                CURSOR_POS(star->GetQueryLocation()));
				}
				selected_set.insert(std::make_pair(StringValue::Get(child), false));
			}
			// now check the list of all possible expressions and select which ones make it in
			for (auto &expr : star_list) {
				auto str = GetColumnsStringValue(*expr);
				auto entry = selected_set.find(str);
				if (entry != selected_set.end()) {
					new_list.push_back(std::move(expr));
					entry->second = true;
				}
			}
			// check if all expressions found a match
			for (auto &entry : selected_set) {
				if (!entry.second) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
					                ERR_MSG("Column \"", entry.first, "\" was selected but was not found in the FROM clause"));
				}
			}
			star_list = std::move(new_list);
		} else {
			THROW_SQL_ERROR(
			    ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
			    ERR_MSG("COLUMNS expects either a VARCHAR argument (regex) or a LIST of VARCHAR (list of columns)"),
			    CURSOR_POS(star->GetQueryLocation()));
		}
	}
	//! We make a copy because we will be replacing the original star
	//! If we have identical stars that also need to be replaced
	//! This causes a heap-use-after-free or other corruption if we don't make a copy to reference instead.
	auto copied_star_p = star->Copy();
	auto &copied_star = copied_star_p->Cast<StarExpression>();

	// now perform the replacement
	if (star_type == StarExpressionType::UNPACKED) {
		if (StarExpression::IsColumnsUnpacked(*expr)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("*COLUMNS not allowed at the root level, use COLUMNS instead"));
		}
		ReplaceUnpackedStarExpression(expr, star_list, copied_star, regex.get());
		new_select_list.push_back(std::move(expr));
		return;
	}
	for (idx_t i = 0; i < star_list.size(); i++) {
		auto new_expr = expr->Copy();
		ReplaceStarExpression(new_expr, star_list[i]);
		if (StarExpression::IsColumns(copied_star)) {
			auto expr = GetResolvedColumnExpression(*star_list[i]);
			if (expr) {
				auto &colref = expr->Cast<ColumnRefExpression>();
				if (new_expr->GetAlias().empty()) {
					new_expr->SetAlias(bind_context.GetColumnDisplayName(colref));
				} else {
					new_expr->SetAlias(
					    Identifier(ReplaceColumnsAlias(new_expr->GetAlias().GetIdentifierName(),
					                                   colref.GetColumnName().GetIdentifierName(), regex.get())));
				}
			}
		}
		new_select_list.push_back(std::move(new_expr));
	}
}

void Binder::ExpandStarExpressions(std::vector<std::unique_ptr<ParsedExpression>> &select_list,
                                   std::vector<std::unique_ptr<ParsedExpression>> &new_select_list) {
	for (auto &select_element : select_list) {
		ExpandStarExpression(std::move(select_element), new_select_list);
	}
}

} // namespace duckdb
