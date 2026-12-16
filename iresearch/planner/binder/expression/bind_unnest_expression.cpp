#include "iresearch/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/scalar/struct_functions.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_expanded_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_parameter_expression.hpp"
#include "iresearch/planner/expression_binder/group_binder.hpp"
#include "iresearch/planner/expression_binder/select_binder.hpp"
#include "iresearch/planner/query_node/bound_select_node.hpp"
#include "iresearch/planner/expression/bound_unnest_expression.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/function/scalar/nested_functions.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/main/settings.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

static std::unique_ptr<Expression> BindStructExtract(ClientContext &context, std::vector<std::unique_ptr<Expression>> arguments,
                                                const LogicalType &child_type) {
	auto result = BindBuiltinScalarExpression(context, StructExtractFun::Name, std::move(arguments));
	if (result->GetReturnType() != child_type) {
		// a NULL input is folded into an untyped NULL constant
		result = BoundCastExpression::AddCastToType(context, std::move(result), child_type);
	}
	return result;
}

static std::unique_ptr<Expression> CreateBoundStructExtract(ClientContext &context, std::unique_ptr<Expression> expr,
                                                       const LogicalType &child_type, const std::vector<std::string> &key_path,
                                                       bool keep_parent_names) {
	std::vector<std::unique_ptr<Expression>> arguments;
	arguments.push_back(std::move(expr));
	arguments.push_back(std::make_unique<BoundConstantExpression>(Value(key_path.back())));
	auto result = BindStructExtract(context, std::move(arguments), child_type);

	if (keep_parent_names) {
		auto alias = absl::StrJoin(key_path, ".");
		if (!alias.empty() && alias[0] == '.') {
			alias.erase(0, 1);
		}
		result->SetAlias(Identifier(std::move(alias)));
	} else {
		result->SetAlias(Identifier(key_path[0]));
	}
	return result;
}

static std::unique_ptr<Expression> CreateBoundStructExtractIndex(ClientContext &context, std::unique_ptr<Expression> expr,
                                                            const LogicalType &child_type, idx_t key) {
	std::vector<std::unique_ptr<Expression>> arguments;
	arguments.push_back(std::move(expr));
	arguments.push_back(std::make_unique<BoundConstantExpression>(Value::BIGINT(int64_t(key))));
	auto result = BindStructExtract(context, std::move(arguments), child_type);

	result->SetAlias(Identifier(absl::StrCat("element", key)));
	return result;
}

static std::unique_ptr<Expression> ExpandStructFields(ClientContext &context, std::unique_ptr<Expression> struct_expr,
                                                 idx_t struct_unnests, bool keep_parent_names) {
	std::vector<std::unique_ptr<Expression>> struct_expressions;
	struct_expressions.push_back(std::move(struct_expr));
	for (idx_t i = 0; i < struct_unnests; i++) {
		std::vector<std::unique_ptr<Expression>> new_expressions;
		// check if there are any structs left
		bool has_structs = false;
		for (auto &expr : struct_expressions) {
			if (StructType::IsStruct(expr->GetReturnType())) {
				// struct! push a struct_extract
				auto &child_types = StructType::GetChildTypes(expr->GetReturnType());
				if (expr->GetReturnType().id() == LogicalTypeId::TUPLE) {
					for (idx_t child_index = 0; child_index < child_types.size(); child_index++) {
						new_expressions.push_back(CreateBoundStructExtractIndex(
						    context, expr->Copy(), child_types[child_index].second, child_index + 1));
					}
				} else {
					for (auto &entry : child_types) {
						std::vector<std::string> current_key_path;
						// During recursive expansion, not all expressions are BoundFunctionExpression
						if (keep_parent_names && expr->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
							current_key_path.emplace_back(expr->GetAlias());
						}
						current_key_path.emplace_back(entry.first);
						new_expressions.push_back(CreateBoundStructExtract(context, expr->Copy(), entry.second,
						                                                   current_key_path, keep_parent_names));
					}
				}
				has_structs = true;
			} else {
				// not a struct - push as-is
				new_expressions.push_back(std::move(expr));
			}
		}
		struct_expressions = std::move(new_expressions);
		if (!has_structs) {
			break;
		}
	}
	return std::make_unique<BoundExpandedExpression>(std::move(struct_expressions));
}

void SelectBinder::ThrowIfUnnestInLambda(const ColumnBinding &column_binding) {
	// Extract the unnests and check if any match the column index.
	auto check_unnests = [&](const BoundUnnestMap &unnests) {
		for (auto &node_pair : unnests) {
			auto &unnest_node = node_pair.second;

			if (unnest_node.index == column_binding.table_index) {
				if (column_binding.column_index < unnest_node.expressions.size()) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
					                ERR_MSG("UNNEST in lambda expressions is not supported"));
				}
			}
		}
	};
	check_unnests(node.unnests.SelectList());
	check_unnests(node.unnests.GroupBy());
}

static void AddUnnestExpression(Binder &binder, BoundUnnestMap &unnests, idx_t current_level,
                                std::unique_ptr<BoundUnnestExpression> result, TableIndex &unnest_table_index,
                                ProjectionIndex &unnest_column_index) {
	auto entry = unnests.find(current_level);
	if (entry == unnests.end()) {
		BoundUnnestNode unnest_node;
		unnest_node.index = binder.GenerateTableIndex();
		unnest_table_index = unnest_node.index;
		unnest_column_index = ColumnBinding::PushExpression(unnest_node.expressions, std::move(result));
		unnests.insert(std::make_pair(current_level, std::move(unnest_node)));
	} else {
		unnest_table_index = entry->second.index;
		unnest_column_index = ColumnBinding::PushExpression(entry->second.expressions, std::move(result));
	}
}

enum class StructUnnestHandling : uint8_t { ALLOW_ROOT, REJECT };

class UnnestLevelGuard {
public:
	explicit UnnestLevelGuard(idx_t &unnest_level) : unnest_level(unnest_level) {
		unnest_level++;
	}
	~UnnestLevelGuard() {
		unnest_level--;
	}

private:
	idx_t &unnest_level;
};

class UnnestBinder {
public:
	UnnestBinder(ExpressionBinder &expression_binder, Binder &binder, ClientContext &context, BoundUnnestMap &unnests,
	             idx_t &unnest_level, StructUnnestHandling struct_handling, std::string struct_error)
	    : expression_binder(expression_binder), binder(binder), context(context), unnests(unnests),
	      unnest_level(unnest_level), struct_handling(struct_handling), struct_error(std::move(struct_error)) {
	}

	BindResult Bind(FunctionExpression &function, idx_t depth, bool root_expression);

private:
	ExpressionBinder &expression_binder;
	Binder &binder;
	ClientContext &context;
	BoundUnnestMap &unnests;
	idx_t &unnest_level;
	StructUnnestHandling struct_handling;
	std::string struct_error;
};

BindResult UnnestBinder::Bind(FunctionExpression &function, idx_t depth, bool root_expression) {
	// bind the children of the function expression
	if (depth > 0) {
		return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                             ERR_MSG("UNNEST() for correlated expressions is not supported yet"),
		                             CURSOR_POS(function.GetQueryLocation())));
	}

	ErrorData error;
	if (function.GetArguments().empty()) {
		return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
		                             ERR_MSG("UNNEST() requires at least one argument"),
		                             CURSOR_POS(function.GetQueryLocation())));
	}

	if (function.Distinct() || function.Filter() || !function.OrderBy()->orders.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
		                ERR_MSG("\"DISTINCT\", \"FILTER\", and \"ORDER BY\" are not applicable to \"UNNEST\""));
	}

	// All unnamed args are list args (come first), named args are keyword params
	auto &args = function.GetArgumentsMutable();
	idx_t num_list_args = 0;
	while (num_list_args < args.size() && args[num_list_args].GetName().empty()) {
		num_list_args++;
	}
	if (num_list_args == 0) {
		return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
		                             ERR_MSG("UNNEST() requires at least one argument"),
		                             CURSOR_POS(function.GetQueryLocation())));
	}

	// Parse keyword arguments (recursive, max_depth, keep_parent_names)
	bool recursive = false;
	optional_idx max_depth_opt;
	bool keep_parent_names = false;
	bool set_returning = false;
	for (idx_t i = num_list_args; i < args.size(); i++) {
		if (args[i].GetExpression().HasParameter()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Parameter not allowed in unnest parameter"),
			                CURSOR_POS(args[i].GetExpression().GetQueryLocation()));
		}
		auto alias = absl::AsciiStrToLower(args[i].GetName().GetIdentifierName());
		auto const_child = expression_binder.BindChild(args[i].GetExpressionMutable(), depth, error);
		if (error.HasError()) {
			return BindResult(std::move(error));
		}
		if (!const_child->IsFoldable()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
			                ERR_MSG("UNNEST parameter \"", alias, "\" must be a constant"),
			                CURSOR_POS(function.GetQueryLocation()));
		}
		auto value = ExpressionExecutor::EvaluateScalar(context, *const_child, true);
		if (value.IsNull()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
			                ERR_MSG("UNNEST parameter \"", alias, "\" cannot be NULL"),
			                CURSOR_POS(function.GetQueryLocation()));
		}
		if (alias == "recursive") {
			recursive = value.GetValue<bool>();
		} else if (alias == "max_depth") {
			max_depth_opt = value.GetValue<uint32_t>();
			if (max_depth_opt.GetIndex() == 0) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
				                ERR_MSG("UNNEST cannot have a max depth of 0"));
			}
		} else if (alias == "keep_parent_names") {
			keep_parent_names = value.GetValue<bool>();
		} else if (alias == "set_returning") {
			set_returning = value.GetValue<bool>();
		} else {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
			                ERR_MSG("Unsupported parameter \"", alias, "\" for unnest"));
		}
	}
	idx_t max_depth = max_depth_opt.IsValid() ? max_depth_opt.GetIndex()
	                  : recursive             ? NumericLimits<idx_t>::Maximum()
	                                          : 1;

	auto outer_unnest_level = unnest_level;
	// Multi-arg unnest: unnest(arr1, arr2, ...) -> multiple columns (PG-compatible)
	if (num_list_args > 1) {
		if (!root_expression) {
			return BindResult(ERROR_DATA(
			    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			    ERR_MSG("UNNEST() with multiple arguments can only be applied as the root element of a SELECT expression"),
			    CURSOR_POS(function.GetQueryLocation())));
		}
		if (max_depth != 1) {
			return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                             ERR_MSG("recursive unnest is not supported with multiple arguments"),
			                             CURSOR_POS(function.GetQueryLocation())));
		}
		std::vector<std::unique_ptr<Expression>> result_exprs;
		for (idx_t i = 0; i < num_list_args; i++) {
			std::unique_ptr<Expression> bound_child;
			{
				UnnestLevelGuard unnest_level_guard(unnest_level);
				bound_child = expression_binder.BindChild(args[i].GetExpressionMutable(), depth, error);
			}
			if (error.HasError()) {
				return BindResult(std::move(error));
			}
			bound_child = BoundCastExpression::AddArrayCastToList(context, std::move(bound_child));
			auto &child_type = bound_child->GetReturnType();

			LogicalType return_type;
			switch (child_type.id()) {
			case LogicalTypeId::UNKNOWN:
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDETERMINATE_DATATYPE), ERR_MSG("Parameter types could not be resolved"));
			case LogicalTypeId::LIST:
				return_type = ListType::GetChildType(child_type);
				break;
			case LogicalTypeId::SQLNULL:
				return_type = child_type;
				break;
			default:
				return BindResult(ERROR_DATA(
				    ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
				    ERR_MSG("UNNEST() can only be applied to lists, arrays and NULL, not ", child_type.ToString()),
				    CURSOR_POS(function.GetQueryLocation())));
			}

			auto unnest_result = std::make_unique<BoundUnnestExpression>(return_type);
			unnest_result->ChildMutable() = std::move(bound_child);

			TableIndex unnest_table_index;
			ProjectionIndex unnest_column_index;
			AddUnnestExpression(binder, unnests, outer_unnest_level, std::move(unnest_result), unnest_table_index,
			                    unnest_column_index);
			Identifier col_name(absl::StrCat("unnest", i + 1));
			result_exprs.push_back(std::make_unique<BoundColumnRefExpression>(
			    std::move(col_name), return_type, ColumnBinding(unnest_table_index, unnest_column_index), depth));
		}
		return BindResult(std::make_unique<BoundExpandedExpression>(std::move(result_exprs)));
	}

	// Single-arg unnest: supports recursive, struct unnest, etc.
	UnnestLevelGuard unnest_level_guard(unnest_level);
	auto child = expression_binder.BindChild(args[0].GetExpressionMutable(), depth, error);
	if (error.HasError()) {
		return BindResult(std::move(error));
	}
	child = BoundCastExpression::AddArrayCastToList(context, std::move(child));
	auto &child_type = child->GetReturnType();

	if (outer_unnest_level > 0) {
		THROW_SQL_ERROR(
		    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		    ERR_MSG("Nested UNNEST calls are not supported - use UNNEST(x, recursive := true) to unnest multiple levels"),
		    CURSOR_POS(function.GetQueryLocation()));
	}

	switch (child_type.id()) {
	case LogicalTypeId::UNKNOWN:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDETERMINATE_DATATYPE), ERR_MSG("Parameter types could not be resolved"));
	case LogicalTypeId::LIST:
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::TUPLE:
	case LogicalTypeId::SQLNULL:
		break;
	default:
		return BindResult(ERROR_DATA(
		    ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
		    ERR_MSG("UNNEST() can only be applied to lists, structs and NULL, not ", child_type.ToString()),
		    CURSOR_POS(function.GetQueryLocation())));
	}

	idx_t list_unnests;
	idx_t struct_unnests = 0;

	auto unnest_expr = std::move(child);
	if (child_type.id() == LogicalTypeId::SQLNULL) {
		list_unnests = 1;
	} else {
		// perform all LIST/ARRAY unnests
		auto type = child_type;
		list_unnests = 0;
		while (type.id() == LogicalTypeId::LIST || type.id() == LogicalTypeId::ARRAY) {
			if (type.id() == LogicalTypeId::LIST) {
				type = ListType::GetChildType(type);
			} else {
				type = ArrayType::GetChildType(type);
			}
			list_unnests++;
			if (list_unnests >= max_depth) {
				break;
			}
		}
		// unnest structs
		if (StructType::IsStruct(type)) {
			struct_unnests = max_depth - list_unnests;
		}
	}
	if (struct_unnests > 0 && struct_handling == StructUnnestHandling::REJECT) {
		child = std::move(unnest_expr);
		return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG(struct_error),
		                             CURSOR_POS(function.GetQueryLocation())));
	}
	if (struct_unnests > 0 && !root_expression) {
		child = std::move(unnest_expr);
		return BindResult(ERROR_DATA(
		    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		    ERR_MSG("UNNEST() on a struct column can only be applied as the root element of a SELECT expression"),
		    CURSOR_POS(function.GetQueryLocation())));
	}
	// perform all LIST unnests
	auto return_type = child_type;
	for (idx_t current_depth = 0; current_depth < list_unnests; current_depth++) {
		if (return_type.id() == LogicalTypeId::LIST) {
			return_type = ListType::GetChildType(return_type);
		} else if (return_type.id() == LogicalTypeId::ARRAY) {
			return_type = ArrayType::GetChildType(return_type);
		}

		if (unnest_expr->GetReturnType().id() == LogicalTypeId::ARRAY) {
			unnest_expr = BoundCastExpression::AddArrayCastToList(context, std::move(unnest_expr));
		}

		auto result = std::make_unique<BoundUnnestExpression>(return_type);
		result->ChildMutable() = std::move(unnest_expr);
		Identifier alias = function.GetAlias().empty() ? Identifier(result->ToString()) : function.GetAlias();

		auto current_level = outer_unnest_level + list_unnests - current_depth - 1;
		TableIndex unnest_table_index;
		ProjectionIndex unnest_column_index;
		AddUnnestExpression(binder, unnests, current_level, std::move(result), unnest_table_index, unnest_column_index);
		// now create a column reference referring to the unnest
		unnest_expr = std::make_unique<BoundColumnRefExpression>(
		    std::move(alias), return_type, ColumnBinding(unnest_table_index, unnest_column_index), depth);
	}
	// now perform struct unnests, if any
	if (struct_unnests > 0) {
		unnest_expr = ExpandStructFields(context, std::move(unnest_expr), struct_unnests, keep_parent_names);
	}
	if (set_returning && unnest_expr->GetReturnType().id() == LogicalTypeId::STRUCT &&
	    StructType::GetChildCount(unnest_expr->GetReturnType()) == 1) {
		auto alias = unnest_expr->GetAlias();
		std::vector<std::string> key_path {StructType::GetChildName(unnest_expr->GetReturnType(), 0).GetIdentifierName()};
		auto child_type = StructType::GetChildType(unnest_expr->GetReturnType(), 0);
		unnest_expr = CreateBoundStructExtract(context, std::move(unnest_expr), child_type, key_path, false);
		unnest_expr->SetAlias(std::move(alias));
	}
	return BindResult(std::move(unnest_expr));
}

static bool IsSetReturningCall(const FunctionExpression &function) {
	for (auto &argument : function.GetArguments()) {
		auto &expression = argument.GetExpression();
		if (argument.GetName() == "set_returning" && expression.GetExpressionClass() == ExpressionClass::CONSTANT &&
		    expression.Cast<ConstantExpression>().GetLiteral() == Literal::Boolean(true)) {
			return true;
		}
	}
	return false;
}

BindResult SelectBinder::BindUnnest(FunctionExpression &function, idx_t depth, bool root_expression) {
	if (inside_window || inside_aggregate || inside_try) {
		return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG(UnsupportedUnnestMessage()),
		                             CURSOR_POS(function.GetQueryLocation())));
	}
	const bool reuse_call = depth == 0 && unnest_level == 0 && IsSetReturningCall(function);
	auto &unnests = node.unnests.SelectList();
	std::unique_ptr<ParsedExpression> call;
	if (reuse_call) {
		auto entry = unnests.find(unnest_level);
		if (entry != unnests.end()) {
			for (auto &bound_call : entry->second.calls) {
				if (bound_call.first->Equals(function)) {
					auto result = bound_call.second->Copy();
					if (!function.GetAlias().empty()) {
						result->SetAlias(function.GetAlias());
					}
					return BindResult(std::move(result));
				}
			}
		}
		call = function.Copy();
	}
	UnnestBinder unnest_binder(*this, binder, context, unnests, unnest_level, StructUnnestHandling::ALLOW_ROOT,
	                           "UNNEST of struct cannot be used in GROUP BY clause");
	auto result = unnest_binder.Bind(function, depth, root_expression);
	if (call && !result.HasError() && result.expression->GetExpressionClass() != ExpressionClass::BOUND_EXPANDED) {
		auto entry = unnests.find(unnest_level);
		D_ASSERT(entry != unnests.end());
		entry->second.calls.emplace_back(std::move(call), result.expression->Copy());
	}
	return result;
}

BindResult SelectBinder::BindStar(StarExpression &expr, idx_t depth, bool root_expression) {
	if (!expr.Expression() || expr.IsColumns() || !root_expression) {
		return ExpressionBinder::BindStar(expr, depth, root_expression);
	}
	auto parsed = expr.Expression()->Copy();
	const bool call = parsed->GetExpressionClass() == ExpressionClass::FUNCTION;
	ErrorData error;
	whole_row_call = call;
	auto struct_expr = BindChild(expr.ExpressionMutable(), depth, error);
	whole_row_call = false;
	if (error.HasError()) {
		return BindResult(std::move(error));
	}
	if (!StructType::IsStruct(struct_expr->GetReturnType())) {
		return BindResult(ERROR_DATA(
		    ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
		    ERR_MSG("Cannot extract field from expression \"", expr.ToString(), "\" because it is not a struct"),
		    CURSOR_POS(expr.GetQueryLocation())));
	}
	if (!struct_expr->HasSubquery()) {
		return BindResult(ExpandStructFields(context, std::move(struct_expr), 1, false));
	}
	const auto type = struct_expr->GetReturnType();
	const bool tuple = type.id() == LogicalTypeId::TUPLE;
	const auto &children = StructType::GetChildTypes(type);
	std::vector<std::unique_ptr<Expression>> fields;
	for (idx_t i = 0; i < children.size(); i++) {
		auto source = std::move(struct_expr);
		if (!source) {
			auto copy = parsed->Copy();
			whole_row_call = call;
			source = BindChild(copy, depth, error);
			whole_row_call = false;
			if (error.HasError()) {
				return BindResult(std::move(error));
			}
		}
		fields.push_back(tuple ? CreateBoundStructExtractIndex(context, std::move(source), children[i].second, i + 1)
		                       : CreateBoundStructExtract(context, std::move(source), children[i].second,
		                                                  {children[i].first.GetIdentifierName()}, false));
	}
	return BindResult(std::make_unique<BoundExpandedExpression>(std::move(fields)));
}

BindResult GroupBinder::BindUnnest(FunctionExpression &function, idx_t depth, bool root_expression) {
	if (inside_try) {
		return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG(UnsupportedUnnestMessage()),
		                             CURSOR_POS(function.GetQueryLocation())));
	}
	UnnestBinder unnest_binder(*this, binder, context, node.unnests.GroupBy(), unnest_level,
	                           StructUnnestHandling::REJECT, "UNNEST of struct cannot be used in GROUP BY clause");
	return unnest_binder.Bind(function, depth, root_expression);
}

} // namespace duckdb
