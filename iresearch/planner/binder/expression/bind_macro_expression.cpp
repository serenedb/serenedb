#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/scalar_macro_catalog_entry.hpp"
#include "iresearch/catalog/permissions.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/catalog/entry_lookup_info.hpp"
#include "iresearch/common/enums/expression_type.hpp"
#include "iresearch/common/enums/on_entry_not_found.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/type_visitor.hpp"
#include <memory>
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/scalar_macro_function.hpp"
#include "iresearch/parser/expression/case_expression.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/conjunction_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/parser/expression/positional_reference_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/expression/subquery_expression.hpp"
#include "iresearch/parser/expression/window_expression.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/result_modifier.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/tableref/emptytableref.hpp"
#include "iresearch/parser/tableref/joinref.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/expression_binder/select_bind_state.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/expression/bound_subquery_expression.hpp"
#include "iresearch/planner/operator/logical_secure_view.hpp"
#include "iresearch/parser/expression/lambda_expression.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

namespace {

constexpr idx_t MAX_ARGUMENT_LITERAL_SIZE = 1 << 12;

bool IsTrivialMacroArgument(const ParsedExpression &argument) {
	switch (argument.GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF: {
		auto &column = argument.Cast<ColumnRefExpression>();
		return column.IsQualified() || !column.IsMacroArgument();
	}
	case ExpressionClass::CONSTANT:
	case ExpressionClass::LAMBDA_REF:
	case ExpressionClass::PARAMETER:
	case ExpressionClass::STAR:
	case ExpressionClass::LAMBDA:
	case ExpressionClass::DEFAULT:
		return true;
	case ExpressionClass::CAST:
		return argument.Cast<CastExpression>().Child().GetExpressionClass() == ExpressionClass::CONSTANT;
	case ExpressionClass::FUNCTION: {
		auto &function = argument.Cast<FunctionExpression>();
		return function.FunctionName() == "struct_pack" &&
		       absl::c_all_of(function.GetArguments(), [](const FunctionArgument &field) {
			       return field.GetExpression().GetExpressionClass() == ExpressionClass::COLUMN_REF;
		       });
	}
	default:
		return false;
	}
}

void ResolvePositionalReferences(std::unique_ptr<ParsedExpression> &expr, BindContext &bind_context) {
	switch (expr->GetExpressionClass()) {
	case ExpressionClass::POSITIONAL_REFERENCE: {
		auto column = bind_context.PositionToColumn(expr->Cast<PositionalReferenceExpression>());
		column->SetAlias(expr->GetAlias());
		column->SetNamedParameter(expr->IsNamedParameter());
		column->SetQueryLocation(expr->GetQueryLocation());
		expr = std::move(column);
		return;
	}
	case ExpressionClass::SUBQUERY:
		return;
	default:
		ParsedExpressionIterator::EnumerateChildren(
		    *expr, [&](std::unique_ptr<ParsedExpression> &child) { ResolvePositionalReferences(child, bind_context); });
		return;
	}
}

optional_ptr<SelectNode> SingleItemSelect(ParsedExpression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::SUBQUERY) {
		return nullptr;
	}
	auto &subquery = expr.Cast<SubqueryExpression>();
	auto &node = subquery.SubqueryMutable()->node;
	if (subquery.GetSubqueryType() != SubqueryType::SCALAR || node->type != QueryNodeType::SELECT_NODE) {
		return nullptr;
	}
	auto &select = node->Cast<SelectNode>();
	if (!select.cte_map.map.empty() || select.select_list.size() != 1 || !select.modifiers.empty() ||
	    select.from_table->type != TableReferenceType::EMPTY_FROM || select.where_clause ||
	    !select.groups.group_expressions.empty() || !select.groups.grouping_sets.empty() || select.having ||
	    select.qualify || select.sample || select.aggregate_handling != AggregateHandling::STANDARD_HANDLING) {
		return nullptr;
	}
	return select;
}

bool ReferencesColumn(std::unique_ptr<ParsedExpression> &expr,
                      const std::function<bool(const ColumnRefExpression &)> &matches) {
	if (expr->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		return matches(expr->Cast<ColumnRefExpression>());
	}
	bool found = false;
	auto visit = [&](std::unique_ptr<ParsedExpression> &child) {
		found = found || ReferencesColumn(child, matches);
	};
	if (expr->GetExpressionClass() == ExpressionClass::SUBQUERY) {
		ParsedExpressionIterator::EnumerateQueryNodeChildren(*expr->Cast<SubqueryExpression>().SubqueryMutable()->node,
		                                                     visit);
	}
	ParsedExpressionIterator::EnumerateChildren(*expr, visit);
	return found;
}

optional_idx ParameterPosition(const ColumnRefExpression &column_ref, DummyBinding &parameters) {
	auto &names = column_ref.ColumnNames();
	if (names.size() == 2 && names[0].StartsWith(DummyBinding::DUMMY_NAME) && parameters.HasMatchingBinding(names[1])) {
		return 1;
	}
	if (names.size() > 1 && names[0] == parameters.dummy_name && parameters.HasMatchingBinding(names[1])) {
		return 1;
	}
	if (parameters.HasMatchingBinding(names[0])) {
		return 0;
	}
	return optional_idx();
}

bool IsLambdaParameter(const std::vector<identifier_set_t> &lambda_params, const ColumnRefExpression &column_ref) {
	return !column_ref.IsQualified() && LambdaExpression::IsLambdaParameter(lambda_params, column_ref.GetName());
}

bool ContainsSubquery(const ParsedExpression &expr) {
	bool found = false;
	ParsedExpressionIterator::VisitExpressionClass(expr, ExpressionClass::SUBQUERY,
	                                               [&](const ParsedExpression &) { found = true; });
	return found;
}

bool ContainsBoundSubquery(const Expression &expr) {
	bool found = expr.GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY;
	ExpressionIterator::EnumerateChildren(
	    expr, [&](const Expression &child) { found = found || ContainsBoundSubquery(child); });
	return found;
}

void ShiftCorrelation(Expression &expr, idx_t levels) {
	D_ASSERT(expr.GetExpressionClass() != ExpressionClass::BOUND_SUBQUERY);
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		expr.Cast<BoundColumnRefExpression>().DepthMutable() += levels;
	}
	ExpressionIterator::EnumerateChildren(expr, [&](Expression &child) { ShiftCorrelation(child, levels); });
}

std::unique_ptr<TableRef> ValuesTable(const Identifier &alias, const std::vector<Identifier> &names,
                                 std::vector<std::unique_ptr<ParsedExpression>> values) {
	auto node = std::make_unique<SelectNode>();
	node->from_table = std::make_unique<EmptyTableRef>();
	node->select_list.reserve(values.size());
	for (idx_t i = 0; i < values.size(); i++) {
		values[i]->SetAlias(names[i]);
		node->select_list.push_back(std::move(values[i]));
	}
	auto statement = std::make_unique<SelectStatement>();
	statement->node = std::move(node);
	return std::make_unique<SubqueryRef>(std::move(statement), alias);
}

std::unique_ptr<ParsedExpression> CallOverArgumentValues(const Identifier &alias, MacroCatalogEntry &function,
                                                    const MacroFunction &overload, idx_t positional,
                                                    DummyBinding &binding,
                                                    std::vector<std::unique_ptr<ParsedExpression>> &arguments) {
	std::vector<FunctionArgument> call_arguments;
	auto node = std::make_unique<SelectNode>();
	node->from_table = ExpressionBinder::LiftArguments(alias, overload, positional, binding, arguments, call_arguments);
	node->select_list.push_back(
	    std::make_unique<FunctionExpression>(function.GetQualifiedName(function.name), std::move(call_arguments)));
	auto statement = std::make_unique<SelectStatement>();
	statement->node = std::move(node);
	auto subquery = std::make_unique<SubqueryExpression>();
	subquery->GetSubqueryTypeMutable() = SubqueryType::SCALAR;
	subquery->SubqueryMutable() = std::move(statement);
	subquery->SetPerCall();
	return std::move(subquery);
}

bool HasExactResultType(const MacroFunction &macro) {
	if (macro.return_types.empty()) {
		return false;
	}
	return !TypeVisitor::Contains(macro.ResultType(), [](const LogicalType &type) {
		switch (type.id()) {
		case LogicalTypeId::INVALID:
		case LogicalTypeId::SQLNULL:
		case LogicalTypeId::UNKNOWN:
		case LogicalTypeId::ANY:
		case LogicalTypeId::TEMPLATE:
		case LogicalTypeId::UNBOUND:
		case LogicalTypeId::DECIMAL:
		case LogicalTypeId::TIMESTAMP:
		case LogicalTypeId::TIMESTAMP_SEC:
		case LogicalTypeId::TIMESTAMP_MS:
		case LogicalTypeId::TIMESTAMP_NS:
			return true;
		default:
			return false;
		}
	});
}

bool IsLambdaParameterList(const LambdaExpression &lambda, DummyBinding &parameters,
                           std::vector<std::reference_wrapper<const ParsedExpression>> &column_refs) {
	std::string error_message;
	column_refs = lambda.ExtractColumnRefExpressions(error_message);
	if (!error_message.empty()) {
		return false;
	}
	if (lambda.GetLambdaSyntaxType() == LambdaSyntaxType::LAMBDA_KEYWORD) {
		return true;
	}
	for (auto &column_ref_expr : column_refs) {
		auto &column_ref = column_ref_expr.get().Cast<ColumnRefExpression>();
		if (!column_ref.IsQualified() && parameters.HasMatchingBinding(column_ref.GetColumnName())) {
			return false;
		}
	}
	return true;
}

bool NamesOnlyParameters(ParsedExpression &expr, DummyBinding &parameters, std::vector<identifier_set_t> &lambda_params,
                         bool &names_parameter) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::SUBQUERY:
		return true;
	case ExpressionClass::COLUMN_REF: {
		auto &column_ref = expr.Cast<ColumnRefExpression>();
		if (IsLambdaParameter(lambda_params, column_ref)) {
			return true;
		}
		const bool parameter = ParameterPosition(column_ref, parameters).IsValid();
		names_parameter |= parameter;
		return parameter;
	}
	case ExpressionClass::LAMBDA: {
		auto &lambda = expr.Cast<LambdaExpression>();
		std::vector<std::reference_wrapper<const ParsedExpression>> column_refs;
		if (!IsLambdaParameterList(lambda, parameters, column_refs)) {
			break;
		}
		lambda_params.emplace_back();
		for (auto &column_ref : column_refs) {
			lambda_params.back().insert(column_ref.get().Cast<ColumnRefExpression>().GetName());
		}
		const bool only = NamesOnlyParameters(*lambda.RightMutable(), parameters, lambda_params, names_parameter);
		lambda_params.pop_back();
		return only;
	}
	default:
		break;
	}
	bool only = true;
	ParsedExpressionIterator::EnumerateChildren(expr, [&](ParsedExpression &child) {
		only = NamesOnlyParameters(child, parameters, lambda_params, names_parameter) && only;
	});
	return only;
}

bool AggregatesOnlyParameters(ParsedExpression &expr, DummyBinding &parameters,
                              std::vector<identifier_set_t> &lambda_params) {
	bool names_parameter = false;
	return NamesOnlyParameters(expr, parameters, lambda_params, names_parameter) && names_parameter;
}

} // namespace

MacroFunctionLookup ExpressionBinder::LookupMacroFunction(const FunctionExpression &function) {
	auto &name = function.FunctionName();
	if (IsUnnestFunction(name) || IsSelectListSetReturningFunction(name)) {
		return MacroFunctionLookup {MacroFunctionKind::SET_RETURNING, nullptr};
	}
	auto &qualified_name = function.GetQualifiedName();
	auto &functions = binder.global_binder_state->macro_functions;
	auto cached = functions.find(qualified_name);
	if (cached != functions.end()) {
		return cached->second;
	}
	MacroFunctionLookup lookup;
	auto entry = ProbeCatalogEntry(EntryLookupInfo(CatalogType::SCALAR_FUNCTION_ENTRY, qualified_name));
	if (entry) {
		switch (entry->type) {
		case CatalogType::SCALAR_FUNCTION_ENTRY: {
			lookup.kind = MacroFunctionKind::FUNCTION;
			for (auto &overload : entry->Cast<ScalarFunctionCatalogEntry>().functions.functions) {
				if (overload->GetStability() == FunctionStability::VOLATILE) {
					lookup.kind = MacroFunctionKind::VOLATILE_FUNCTION;
				}
			}
			break;
		}
		case CatalogType::MACRO_ENTRY:
			lookup.kind = MacroFunctionKind::MACRO;
			lookup.macro = entry->Cast<ScalarMacroCatalogEntry>();
			break;
		case CatalogType::AGGREGATE_FUNCTION_ENTRY:
			lookup.kind = MacroFunctionKind::AGGREGATE;
			break;
		default:
			break;
		}
	}
	functions.emplace(qualified_name, lookup);
	return lookup;
}

void ExpressionBinder::AnalyzeMacroBody(ParsedExpression &expr, bool shareable, bool aggregated, bool in_subquery,
                                        std::vector<identifier_set_t> &lambda_params, DummyBinding &parameters,
                                        MacroBodyUse &use) {
	auto analyze = [&](ParsedExpression &child, bool child_shareable, bool child_aggregated) {
		AnalyzeMacroBody(child, child_shareable, child_aggregated, in_subquery, lambda_params, parameters, use);
	};
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF: {
		auto &column_ref = expr.Cast<ColumnRefExpression>();
		auto position = ParameterPosition(column_ref, parameters);
		if (IsLambdaParameter(lambda_params, column_ref) || !position.IsValid()) {
			return;
		}
		auto parameter = use.parameters.find(column_ref.ColumnNames()[position.GetIndex()]);
		if (parameter == use.parameters.end()) {
			return;
		}
		parameter->second.references++;
		parameter->second.shareable &= shareable;
		parameter->second.aggregated |= aggregated;
		parameter->second.caller_aggregated |= aggregated && !in_subquery;
		parameter->second.caller_plain |= !aggregated || in_subquery;
		for (auto &names : lambda_params) {
			parameter->second.lambda_names.insert(names.begin(), names.end());
		}
		return;
	}
	case ExpressionClass::FUNCTION: {
		auto &function = expr.Cast<FunctionExpression>();
		UnfoldParameterDotCall(function, parameters);
		auto lookup = LookupMacroFunction(function);
		std::vector<std::reference_wrapper<const ScalarMacroFunction>> overloads;
		switch (lookup.kind) {
		case MacroFunctionKind::FUNCTION:
			break;
		case MacroFunctionKind::VOLATILE_FUNCTION:
			use.is_volatile = true;
			break;
		case MacroFunctionKind::MACRO:
			for (auto &overload : lookup.macro->macros) {
				auto &overload_def = overload->Cast<ScalarMacroFunction>();
				auto &overload_use = GetMacroBodyUse(overload_def, lookup.macro->name);
				use.is_volatile |= overload_use.is_volatile;
				use.lambda_body &= overload_use.lambda_body;
				use.level_independent &= overload_use.level_independent;
				use.subquery |= overload_use.subquery;
				const bool takes_named = absl::c_all_of(function.GetArguments(), [&](const FunctionArgument &argument) {
					auto &expression = argument.GetExpression();
					return !expression.IsNamedParameter() ||
					       absl::c_any_of(overload_def.parameters, [&](const std::unique_ptr<ParsedExpression> &parameter) {
						       return parameter->Cast<ColumnRefExpression>().GetColumnName() == expression.GetAlias();
					       });
				});
				if (function.GetArguments().size() <= overload_def.parameters.size() && takes_named) {
					overloads.push_back(overload_def);
				}
			}
			if (overloads.empty()) {
				shareable = false;
			}
			break;
		case MacroFunctionKind::AGGREGATE:
			aggregated = aggregated || AggregatesOnlyParameters(expr, parameters, lambda_params);
			use.lambda_body = false;
			use.level_independent = false;
			shareable = false;
			break;
		case MacroFunctionKind::SET_RETURNING:
		case MacroFunctionKind::OTHER:
			use.lambda_body = false;
			use.level_independent = false;
			shareable = false;
			break;
		}
		idx_t position = 0;
		for (auto &argument : function.GetArgumentsMutable()) {
			auto &child = *argument.GetExpressionMutable();
			bool child_shareable = shareable;
			bool inner_aggregated = false;
			const bool named = child.IsNamedParameter();
			for (auto &overload : overloads) {
				auto &inner_use = GetMacroBodyUse(overload.get(), lookup.macro->name);
				auto &parameter_name =
				    named ? child.GetAlias()
				          : overload.get().parameters[position]->Cast<ColumnRefExpression>().GetColumnName();
				auto parameter = inner_use.parameters.find(parameter_name);
				child_shareable &= parameter != inner_use.parameters.end() && parameter->second.shareable;
				inner_aggregated |= parameter != inner_use.parameters.end() && parameter->second.aggregated;
			}
			if (!named) {
				position++;
			}
			const bool child_aggregated =
			    aggregated || (inner_aggregated && AggregatesOnlyParameters(child, parameters, lambda_params));
			if (child.GetExpressionClass() != ExpressionClass::LAMBDA) {
				analyze(child, child_shareable, child_aggregated);
				continue;
			}
			auto &lambda = child.Cast<LambdaExpression>();
			std::vector<std::reference_wrapper<const ParsedExpression>> column_refs;
			if (!IsLambdaParameterList(lambda, parameters, column_refs)) {
				analyze(*lambda.LeftMutable(), child_shareable, child_aggregated);
				analyze(*lambda.RightMutable(), child_shareable, child_aggregated);
				continue;
			}
			lambda_params.emplace_back();
			for (auto &column_ref : column_refs) {
				lambda_params.back().insert(column_ref.get().Cast<ColumnRefExpression>().GetName());
			}
			analyze(*lambda.RightMutable(), child_shareable, child_aggregated);
			lambda_params.pop_back();
		}
		if (function.Filter()) {
			analyze(*function.FilterMutable(), false, aggregated);
		}
		if (function.OrderBy()) {
			for (auto &order : function.OrderByMutable()->orders) {
				analyze(*order.expression, false, aggregated);
			}
		}
		return;
	}
	case ExpressionClass::SUBQUERY: {
		use.lambda_body = false;
		use.subquery = true;
		auto &subquery = expr.Cast<SubqueryExpression>().Subquery();
		const auto level_independent = use.level_independent;
		ParsedExpressionIterator::EnumerateQueryNodeChildren(*subquery->node, [&](std::unique_ptr<ParsedExpression> &child) {
			AnalyzeMacroBody(*child, false, false, true, lambda_params, parameters, use);
		});
		use.level_independent = level_independent;
		ParsedExpressionIterator::EnumerateChildren(
		    expr, [&](ParsedExpression &child) { analyze(child, false, aggregated); });
		return;
	}
	case ExpressionClass::WINDOW:
	case ExpressionClass::STAR:
		use.lambda_body = false;
		use.level_independent = false;
		ParsedExpressionIterator::EnumerateChildren(
		    expr, [&](ParsedExpression &child) { analyze(child, false, aggregated); });
		return;
	case ExpressionClass::CASE: {
		auto &case_expr = expr.Cast<CaseExpression>();
		for (idx_t check = 1; case_expr.Operand() && check < case_expr.CaseChecks().size(); check++) {
			analyze(*case_expr.OperandMutable(), shareable, aggregated);
		}
		ParsedExpressionIterator::EnumerateChildren(
		    expr, [&](ParsedExpression &child) { analyze(child, shareable, aggregated); });
		return;
	}
	default:
		ParsedExpressionIterator::EnumerateChildren(
		    expr, [&](ParsedExpression &child) { analyze(child, shareable, aggregated); });
		return;
	}
}

const MacroBodyUse &ExpressionBinder::GetMacroBodyUse(const ScalarMacroFunction &macro_def, const Identifier &name) {
	auto &uses = binder.global_binder_state->macro_body_uses;
	auto cached = uses.find(&macro_def);
	if (cached != uses.end()) {
		return cached->second;
	}
	auto &use = uses[&macro_def];
	use.is_volatile = true;
	use.lambda_body = false;
	use.level_independent = false;

	std::vector<Identifier> names;
	names.reserve(macro_def.parameters.size());
	for (auto &parameter : macro_def.parameters) {
		names.push_back(parameter->Cast<ColumnRefExpression>().GetColumnName());
	}
	std::vector<LogicalType> types(names.size(), LogicalType::UNKNOWN);
	DummyBinding parameters(std::move(types), std::move(names), name.GetIdentifierName());
	auto analyze = [&](const ParsedExpression &expression) {
		MacroBodyUse result;
		for (auto &parameter : parameters.GetColumnNames()) {
			result.parameters[parameter];
		}
		auto body = expression.Copy();
		auto dummy_binder = Binder::CreateBinder(context);
		dummy_binder->macro_binding = &parameters;
		ExpressionBinder::QualifyColumnNames(*dummy_binder, body);
		std::vector<identifier_set_t> lambda_params;
		AnalyzeMacroBody(*body, true, false, false, lambda_params, parameters, result);
		return result;
	};
	if (!macro_def.query_body) {
		auto select = SingleItemSelect(*macro_def.expression);
		if (select) {
			auto &item = *select->select_list[0];
			auto result = analyze(item);
			if (result.level_independent) {
				result.select_item = item;
				use = std::move(result);
				return use;
			}
		}
	}
	use = analyze(*macro_def.expression);
	return use;
}

void ExpressionBinder::ShareAliasReferences(std::unique_ptr<ParsedExpression> &expr, SelectBindState &bind_state) {
	std::vector<Identifier> names;
	ParsedExpressionIterator::VisitExpressionClass(
	    *expr, ExpressionClass::COLUMN_REF, [&](const ParsedExpression &child) {
		    auto &column_ref = child.Cast<ColumnRefExpression>();
		    auto &name = column_ref.GetColumnName();
		    if (!column_ref.IsQualified() && bind_state.alias_map.count(name) && !absl::c_linear_search(names, name)) {
			    names.push_back(name);
		    }
	    });
	if (names.empty()) {
		return;
	}
	DummyBinding aliases(std::vector<LogicalType>(names.size(), LogicalType::UNKNOWN), names, std::string());
	MacroBodyUse use;
	for (auto &name : names) {
		use.parameters[name];
	}
	std::vector<identifier_set_t> lambda_params;
	AnalyzeMacroBody(*expr, true, false, false, lambda_params, aliases, use);
	if (!use.lambda_body) {
		return;
	}
	std::vector<Identifier> shared;
	for (auto &name : names) {
		auto &parameter = use.parameters[name];
		if (parameter.references < 2 || !parameter.shareable) {
			continue;
		}
		bool captured = false;
		auto &aliased = *bind_state.original_expressions[bind_state.alias_map.find(name)->second];
		ParsedExpressionIterator::VisitExpressionClass(
		    aliased, ExpressionClass::COLUMN_REF, [&](const ParsedExpression &child) {
			    auto &column_name = child.Cast<ColumnRefExpression>().GetColumnName();
			    captured |= parameter.lambda_names.count(column_name) > 0;
		    });
		if (!captured) {
			shared.push_back(name);
		}
	}
	if (shared.empty()) {
		return;
	}
	std::vector<std::string> parameter_names;
	std::vector<std::unique_ptr<ParsedExpression>> references;
	for (idx_t i = 0; i < shared.size(); i++) {
		parameter_names.push_back(absl::StrCat("0_alias_", binder.global_binder_state->shared_macro_arguments++));
		references.push_back(std::make_unique<ColumnRefExpression>(Identifier(parameter_names.back())));
	}
	DummyBinding binding(std::vector<LogicalType>(shared.size(), LogicalType::UNKNOWN), shared, std::string());
	binding.arguments = &references;
	auto outer_binding = macro_binding;
	macro_binding = &binding;
	ReplaceMacroParameters(expr, lambda_params);
	macro_binding = outer_binding;
	auto alias = expr->GetAlias();
	std::vector<std::unique_ptr<ParsedExpression>> invoke_arguments;
	invoke_arguments.reserve(shared.size() + 1);
	invoke_arguments.push_back(std::make_unique<LambdaExpression>(std::move(parameter_names), std::move(expr)));
	for (auto &name : shared) {
		invoke_arguments.push_back(std::make_unique<ColumnRefExpression>(name));
	}
	auto invoke = std::make_unique<FunctionExpression>("invoke", std::move(invoke_arguments));
	invoke->BuiltinMutable() = true;
	expr = std::move(invoke);
	expr->SetAlias(std::move(alias));
}

BindResult ExpressionBinder::BindMacroArgumentType(std::unique_ptr<ParsedExpression> &argument, idx_t depth) {
	auto &probing = binder.global_binder_state->macro_type_probing;
	probing++;
	absl::Cleanup end_probe = [&probing] {
		probing--;
	};
	return BindExpression(argument, depth);
}

std::vector<bool> ExpressionBinder::MacroArgumentsBindInPlace(FunctionExpression &function,
                                                         ScalarMacroCatalogEntry &macro_func,
                                                         std::vector<std::optional<MacroArgumentScan>> &scans) {
	std::vector<bool> result;
	const bool typed = absl::c_any_of(macro_func.macros, [](const std::unique_ptr<MacroFunction> &macro) {
		return absl::c_any_of(macro->types,
		                      [](const LogicalType &type) { return type.id() != LogicalTypeId::UNKNOWN; });
	});
	if (!typed) {
		return result;
	}
	auto &arguments = function.GetArgumentsMutable();
	result.reserve(arguments.size());
	idx_t position = 0;
	for (idx_t i = 0; i < arguments.size(); i++) {
		auto &expression = *arguments[i].GetExpressionMutable();
		const bool named = expression.IsNamedParameter();
		bool in_place = true;
		for (auto &macro : macro_func.macros) {
			auto &macro_def = macro->Cast<ScalarMacroFunction>();
			Identifier parameter;
			if (named) {
				parameter = expression.GetAlias();
			} else if (position < macro_def.parameters.size()) {
				parameter = macro_def.parameters[position]->Cast<ColumnRefExpression>().GetColumnName();
			} else {
				continue;
			}
			auto &use = GetMacroBodyUse(macro_def, macro_func.name);
			auto entry = use.parameters.find(parameter);
			if (entry == use.parameters.end()
			        ? named
			        : entry->second.caller_aggregated ||
			              (!entry->second.shareable && !macro_def.query_body && !use.subquery)) {
				in_place = false;
				break;
			}
		}
		if (in_place) {
			auto &scan = ScanMacroArgument(expression, scans[i]);
			in_place = !scan.blocked && !scan.set_returning && !scan.subquery;
		}
		if (!named) {
			position++;
		}
		result.push_back(in_place);
	}
	return result;
}

void ExpressionBinder::ReplaceMacroParametersInLambda(FunctionExpression &function,
                                                      std::vector<identifier_set_t> &lambda_params,
                                                      optional_ptr<MacroCall> call, bool in_query) {
	for (auto &child : function.GetArgumentsMutable()) {
		if (child.GetExpression().GetExpressionClass() != ExpressionClass::LAMBDA) {
			ReplaceMacroParameters(child.GetExpressionMutable(), lambda_params, call, in_query);
			continue;
		}

		// Special-handling for LHS lambda parameters.
		// We do not replace them, and we add them to the lambda_params vector.
		auto &lambda_expr = child.GetExpressionMutable()->Cast<LambdaExpression>();
		std::string error_message;
		auto column_ref_expressions = lambda_expr.ExtractColumnRefExpressions(error_message);

		// The LHS is not a valid lambda parameter list, or a single-arrow LHS
		// names a macro parameter: this arrow is a JSON extract, not a lambda.
		bool treat_as_json_extract = !error_message.empty();
		if (!treat_as_json_extract && lambda_expr.GetLambdaSyntaxType() != LambdaSyntaxType::LAMBDA_KEYWORD) {
			for (const auto &column_ref_expr : column_ref_expressions) {
				const auto &column_ref = column_ref_expr.get().Cast<ColumnRefExpression>();
				if (!column_ref.IsQualified() && macro_binding->HasMatchingBinding(column_ref.GetColumnName())) {
					treat_as_json_extract = true;
					break;
				}
			}
		}
		if (treat_as_json_extract) {
			// Possibly a JSON function, replace both LHS and RHS.
			ReplaceMacroParameters(lambda_expr.LeftMutable(), lambda_params, call, in_query);
			ReplaceMacroParameters(lambda_expr.RightMutable(), lambda_params, call, in_query);
			continue;
		}

		// Push the lambda parameter names of this level.
		lambda_params.emplace_back();
		for (const auto &column_ref_expr : column_ref_expressions) {
			const auto &column_ref = column_ref_expr.get().Cast<ColumnRefExpression>();
			lambda_params.back().emplace(column_ref.GetName());
		}

		// Only replace in the RHS of the expression.
		ReplaceMacroParameters(lambda_expr.RightMutable(), lambda_params, call, in_query);

		lambda_params.pop_back();
	}
}

void ExpressionBinder::UnfoldParameterDotCall(FunctionExpression &function, DummyBinding &parameters) {
	auto &name = function.GetQualifiedName();
	if (name.Schema().empty() || !parameters.HasMatchingBinding(name.Schema())) {
		return;
	}
	std::vector<Identifier> column;
	if (!name.Catalog().empty()) {
		if (name.Catalog() != parameters.dummy_name) {
			return;
		}
		column.push_back(name.Catalog());
	}
	column.push_back(name.Schema());
	if (ProbeCatalogEntry(EntryLookupInfo(CatalogType::SCALAR_FUNCTION_ENTRY, name))) {
		return;
	}
	QualifiedName unqualified(name.Name());
	if (!ProbeCatalogEntry(EntryLookupInfo(CatalogType::SCALAR_FUNCTION_ENTRY, unqualified))) {
		return;
	}
	std::unique_ptr<ParsedExpression> parameter = std::make_unique<ColumnRefExpression>(std::move(column));
	auto &arguments = function.GetArgumentsMutable();
	arguments.insert(arguments.begin(), std::move(parameter));
	function.SetQualifiedName(std::move(unqualified));
}

idx_t ExpressionBinder::MacroParameterReferenceFor(MacroCall &call, const ColumnRefExpression &colref, idx_t names) {
	auto index = macro_binding->GetBindingIndex(colref.ColumnNames()[names - 1]);
	if (call.references.empty()) {
		call.references.resize(2 * macro_binding->GetColumnNames().size());
	}
	auto &reference = call.references[index * 2 + names - 1];
	if (!reference.IsValid()) {
		auto argument = (*macro_binding->arguments)[index]->Copy();
		MaterializeMacroParameters(argument);
		auto &parameters = binder.global_binder_state->macro_parameters;
		reference = parameters.size();
		parameters.push_back(MacroParameterReference {std::move(argument), call.caller, names});
	}
	return reference.GetIndex();
}

void ExpressionBinder::MaterializeMacroParameters(std::unique_ptr<ParsedExpression> &expr) {
	switch (expr->GetExpressionClass()) {
	case ExpressionClass::SUBQUERY:
		return;
	case ExpressionClass::COLUMN_REF: {
		auto &column = expr->Cast<ColumnRefExpression>();
		if (!column.MacroParameter().IsValid()) {
			return;
		}
		if (ResolveMacroParameter(column).found) {
			column.SetMacroParameter(optional_idx());
		} else {
			expr = MacroParameterArgument(column);
		}
		return;
	}
	default:
		ParsedExpressionIterator::EnumerateChildren(
		    *expr, [&](std::unique_ptr<ParsedExpression> &child) { MaterializeMacroParameters(child); });
		return;
	}
}

void ExpressionBinder::ReplaceMacroParameters(std::unique_ptr<ParsedExpression> &expr,
                                              std::vector<identifier_set_t> &lambda_params, optional_ptr<MacroCall> call,
                                              bool in_query) {
	switch (expr->GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF: {
		// If the expression is a column reference, we replace it with its argument.
		auto &col_ref = expr->Cast<ColumnRefExpression>();
		if (col_ref.MacroParameter().IsValid() || IsLambdaParameter(lambda_params, col_ref)) {
			return;
		}
		if (call && in_query) {
			auto position = ParameterPosition(col_ref, *macro_binding);
			if (position.IsValid()) {
				col_ref.SetMacroParameter(MacroParameterReferenceFor(*call, col_ref, position.GetIndex() + 1));
			}
			return;
		}

		bool bind_macro_parameter = false;
		if (col_ref.IsQualified()) {
			// the table qualifier is the component directly before the column name
			auto &names = col_ref.ColumnNames();
			if (names[names.size() - 2].StartsWith(DummyBinding::DUMMY_NAME)) {
				bind_macro_parameter = true;
			}
		} else {
			bind_macro_parameter = macro_binding->HasMatchingBinding(col_ref.GetColumnName());
		}

		if (bind_macro_parameter) {
			D_ASSERT(macro_binding->HasMatchingBinding(col_ref.GetColumnName()));
			expr = macro_binding->ParamToArg(col_ref);
		}
		return;
	}
	case ExpressionClass::FUNCTION: {
		// Special-handling for lambdas, which are inside function expressions.
		auto &function = expr->Cast<FunctionExpression>();
		if (call && in_query) {
			UnfoldParameterDotCall(function, *macro_binding);
		}
		if (function.IsLambdaFunction()) {
			return ReplaceMacroParametersInLambda(function, lambda_params, call, in_query);
		}
		break;
	}
	case ExpressionClass::SUBQUERY: {
		auto &sq = (expr->Cast<SubqueryExpression>()).Subquery();
		ParsedExpressionIterator::EnumerateQueryNodeChildren(*sq->node, [&](std::unique_ptr<ParsedExpression> &child) {
			ReplaceMacroParameters(child, lambda_params, call, true);
		});
		break;
	}
	default:
		break;
	}

	ParsedExpressionIterator::EnumerateChildren(*expr, [&](std::unique_ptr<ParsedExpression> &child) {
		ReplaceMacroParameters(child, lambda_params, call, in_query);
	});
}

// Find aggregate expression children
void ExpressionBinder::FindAggregateExprs(std::unique_ptr<ParsedExpression> &expr,
                                          std::vector<std::reference_wrapper<std::unique_ptr<ParsedExpression>>> &exprs) {
	if (expr->GetExpressionType() == ExpressionType::FUNCTION) {
		auto &fn_expr = expr->Cast<FunctionExpression>();

		// Look up the function in the catalog, check to see if it is actually an aggregate function
		EntryLookupInfo fn_entry(CatalogType::AGGREGATE_FUNCTION_ENTRY, fn_expr.GetQualifiedName());
		auto entry = ProbeCatalogEntry(fn_entry);

		if (entry && entry->type == CatalogType::AGGREGATE_FUNCTION_ENTRY) {
			exprs.push_back(expr);
			return;
		}
	}

	ParsedExpressionIterator::EnumerateChildren(
	    *expr, [&](std::unique_ptr<ParsedExpression> &child_expr) { FindAggregateExprs(child_expr, exprs); });
}

void ExpressionBinder::UnfoldWindowMacroExpression(std::unique_ptr<ParsedExpression> &expr, ScalarMacroFunction &macro_def) {
	auto macro_copy = macro_def.expression->Copy();
	std::vector<std::reference_wrapper<std::unique_ptr<ParsedExpression>>> aggregate_exprs;
	FindAggregateExprs(macro_copy, aggregate_exprs);

	// Only allowed if the macro body has a single aggregate expression
	if (aggregate_exprs.size() != 1) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
		                ERR_MSG("Window function macro bodies must contain exactly one aggregate function"));
	}

	// The window spec is pushed down to the aggregate function target within the macro body
	std::unique_ptr<ParsedExpression> &agg_expr_ref = aggregate_exprs[0];
	auto &agg_fn_expr = agg_expr_ref->Cast<FunctionExpression>();

	// Transfer the macro function attributes
	auto &window_expr = expr->Cast<WindowExpression>();
	window_expr.SetQualifiedName(agg_fn_expr.GetQualifiedName());
	window_expr.GetArgumentsMutable().clear();
	for (auto &arg : agg_fn_expr.GetArgumentsMutable()) {
		window_expr.GetArgumentsMutable().push_back(std::move(arg));
	}
	if (!window_expr.Distinct()) {
		window_expr.DistinctMutable() = agg_fn_expr.Distinct();
	}
	if (window_expr.Filter() && agg_fn_expr.Filter()) {
		// Two FILTER clauses: combine
		window_expr.FilterMutable() =
		    std::make_unique<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(window_expr.FilterMutable()),
		                                     std::move(agg_fn_expr.FilterMutable()));
	} else if (agg_fn_expr.Filter()) {
		//	One FILTER from the MACRO
		window_expr.FilterMutable() = std::move(agg_fn_expr.FilterMutable());
	}
	// Transfer argument ORDER BYs
	if (agg_fn_expr.OrderBy()) {
		auto clone = agg_fn_expr.OrderBy()->Copy();
		window_expr.ArgOrdersMutable() = std::move(clone->Cast<OrderModifier>().orders);
	}

	// Replace the aggregate expression with the new window expression
	agg_expr_ref = std::move(expr);
	expr = std::move(macro_copy);
}

void ExpressionBinder::ScanMacroArgument(ParsedExpression &argument, MacroArgumentScan &scan) {
	switch (argument.GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF:
		scan.constant = false;
		scan.names.insert(argument.Cast<ColumnRefExpression>().ColumnNames()[0]);
		return;
	case ExpressionClass::LAMBDA_REF:
	case ExpressionClass::POSITIONAL_REFERENCE:
		scan.constant = false;
		return;
	case ExpressionClass::PARAMETER:
		scan.constant = false;
		scan.has_parameter = true;
		return;
	case ExpressionClass::SUBQUERY: {
		scan.constant = false;
		scan.lambda_body = false;
		scan.subquery = true;
		auto &subquery = argument.Cast<SubqueryExpression>().SubqueryMutable();
		ParsedExpressionIterator::EnumerateQueryNodeChildren(*subquery->node, [&](std::unique_ptr<ParsedExpression> &child) {
			if (!scan.blocked) {
				ScanMacroArgument(*child, scan);
			}
		});
		break;
	}
	case ExpressionClass::WINDOW:
		scan.constant = false;
		scan.lambda_body = false;
		break;
	case ExpressionClass::STAR:
		scan.blocked = true;
		scan.lambda_body = false;
		return;
	case ExpressionClass::FUNCTION: {
		auto lookup = LookupMacroFunction(argument.Cast<FunctionExpression>());
		switch (lookup.kind) {
		case MacroFunctionKind::FUNCTION:
			break;
		case MacroFunctionKind::VOLATILE_FUNCTION:
			scan.constant = false;
			break;
		case MacroFunctionKind::MACRO:
			for (auto &overload : lookup.macro->macros) {
				auto &overload_use = GetMacroBodyUse(overload->Cast<ScalarMacroFunction>(), lookup.macro->name);
				scan.lambda_body &= overload_use.lambda_body;
				scan.subquery |= overload_use.subquery;
				scan.constant &= !overload_use.is_volatile && !overload_use.subquery;
			}
			break;
		case MacroFunctionKind::AGGREGATE:
			scan.constant = false;
			scan.lambda_body = false;
			break;
		case MacroFunctionKind::SET_RETURNING:
			scan.constant = false;
			scan.lambda_body = false;
			scan.set_returning = true;
			break;
		case MacroFunctionKind::OTHER:
			scan.blocked = true;
			scan.lambda_body = false;
			return;
		}
		break;
	}
	default:
		break;
	}
	ParsedExpressionIterator::EnumerateChildren(argument, [&](ParsedExpression &child) {
		if (!scan.blocked) {
			ScanMacroArgument(child, scan);
		}
	});
}

const MacroArgumentScan &ExpressionBinder::ScanMacroArgument(ParsedExpression &argument,
                                                             std::optional<MacroArgumentScan> &scan) {
	if (!scan) {
		ScanMacroArgument(argument, scan.emplace());
	}
	return *scan;
}

bool ExpressionBinder::IsSetReturningFunction(const FunctionExpression &function) {
	auto &name = function.FunctionName();
	if (IsUnnestFunction(name) || IsSelectListSetReturningFunction(name)) {
		return true;
	}
	if (ProbeCatalogEntry(EntryLookupInfo(CatalogType::SCALAR_FUNCTION_ENTRY, function.GetQualifiedName()))) {
		return false;
	}
	return ProbeCatalogEntry(EntryLookupInfo(CatalogType::TABLE_FUNCTION_ENTRY, function.GetQualifiedName())) !=
	       nullptr;
}

bool ExpressionBinder::HasSetReturningFunction(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::FUNCTION &&
	    IsSetReturningFunction(expr.Cast<FunctionExpression>())) {
		return true;
	}
	bool found = false;
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](const ParsedExpression &child) { found = found || HasSetReturningFunction(child); });
	return found;
}

bool ExpressionBinder::InlineSqlFunctionBody(ScalarMacroFunction &function) {
	if (!function.query_body) {
		return false;
	}
	auto select = SingleItemSelect(*function.expression);
	if (!select) {
		return false;
	}
	auto &item = select->select_list[0];
	bool blocked = false;
	for (auto expression_class : {ExpressionClass::WINDOW, ExpressionClass::STAR, ExpressionClass::SUBQUERY}) {
		ParsedExpressionIterator::VisitExpressionClass(*item, expression_class,
		                                               [&](const ParsedExpression &) { blocked = true; });
	}
	if (blocked || HasSetReturningFunction(*item)) {
		return false;
	}
	std::vector<std::reference_wrapper<std::unique_ptr<ParsedExpression>>> aggregates;
	FindAggregateExprs(item, aggregates);
	if (!aggregates.empty()) {
		return false;
	}
	auto result = std::move(item);
	result->ClearAlias();
	function.expression = std::move(result);
	function.query_body = false;
	return true;
}

bool ExpressionBinder::ReturnsAtMostOneRow(SelectNode &node, bool from_parameters_only) {
	if (absl::c_any_of(node.select_list,
	                   [&](const std::unique_ptr<ParsedExpression> &item) { return HasSetReturningFunction(*item); })) {
		return false;
	}
	if (from_parameters_only) {
		return true;
	}
	if (!node.groups.group_expressions.empty() || !node.groups.grouping_sets.empty() ||
	    node.aggregate_handling != AggregateHandling::STANDARD_HANDLING) {
		return false;
	}
	bool blocked = false;
	bool has_aggregate = false;
	for (auto &item : node.select_list) {
		ParsedExpressionIterator::VisitExpressionClass(*item, ExpressionClass::WINDOW,
		                                               [&](const ParsedExpression &) { blocked = true; });
		std::vector<std::reference_wrapper<std::unique_ptr<ParsedExpression>>> aggregates;
		FindAggregateExprs(item, aggregates);
		has_aggregate = has_aggregate || !aggregates.empty();
	}
	return has_aggregate && !blocked;
}

void ExpressionBinder::ExpandSqlFunctionBody(DummyBinding &binding, std::vector<std::unique_ptr<ParsedExpression>> &arguments,
                                             std::unique_ptr<ParsedExpression> &expr,
                                             optional_ptr<const ExpressionBinder> caller) {
	ExpandSubqueryArguments(binding, arguments, std::vector<bool>(arguments.size(), true), expr, true, caller);
}

std::vector<bool> ExpressionBinder::BindSubqueryBodyArguments(const MacroBodyUse &use, DummyBinding &binding,
                                                         std::vector<std::unique_ptr<ParsedExpression>> &arguments,
                                                         std::vector<std::optional<MacroArgumentScan>> &scans,
                                                         std::vector<std::unique_ptr<Expression>> &prebound, idx_t depth) {
	auto &names = binding.GetColumnNames();
	auto &bound_arguments = binder.global_binder_state->bound_macro_arguments;
	std::vector<bool> values(arguments.size(), false);
	for (idx_t i = 0; i < arguments.size(); i++) {
		auto parameter = use.parameters.find(names[i]);
		D_ASSERT(parameter != use.parameters.end());
		auto &argument = arguments[i];
		const auto argument_class = argument->GetExpressionClass();
		const bool aggregated = parameter->second.caller_aggregated;
		if (parameter->second.references == 0 || (aggregated && parameter->second.caller_plain) ||
		    (argument_class != ExpressionClass::COLUMN_REF && argument_class != ExpressionClass::FUNCTION &&
		     IsTrivialMacroArgument(*argument))) {
			continue;
		}
		auto &scan = ScanMacroArgument(*argument, scans[i]);
		if (scan.blocked || scan.has_parameter) {
			continue;
		}
		if (scan.subquery) {
			if (ResolvesInScope(*argument)) {
				LiftCallerExpressions(argument, depth);
				values[i] = true;
			}
			continue;
		}
		std::unique_ptr<Expression> bound;
		if (prebound[i]) {
			bound = std::move(prebound[i]);
		} else {
			ErrorData error;
			bound = aggregated ? BindAggregateInput(*argument, depth, error)
			                   : BindSubqueryArgument(*argument, depth, error);
			if (!bound) {
				continue;
			}
		}
		if (ContainsBoundSubquery(*bound)) {
			values[i] = true;
			continue;
		}
		if (bound->IsFoldable() &&
		    !TypeVisitor::Contains(bound->GetReturnType(), [](const LogicalType &type) { return type.HasAlias(); })) {
			Value value;
			if (ExpressionExecutor::TryEvaluateFoldable(context, *bound, value, MAX_ARGUMENT_LITERAL_SIZE)) {
				argument = ConstantExpression::FromValue(value);
				continue;
			}
		}
		values[i] = !aggregated && bound->IsVolatile() && parameter->second.references > 1;
		Identifier name(absl::StrCat("0_macro_bound_", bound_arguments.size()));
		bound_arguments.emplace(name, BoundMacroArgument {std::move(bound), *this});
		argument = ColumnRefExpression::MacroArgument(std::move(name));
	}
	return values;
}

bool ExpressionBinder::ResolvesInScope(ParsedExpression &argument) {
	switch (argument.GetExpressionClass()) {
	case ExpressionClass::SUBQUERY:
		return true;
	case ExpressionClass::COLUMN_REF: {
		auto &column = argument.Cast<ColumnRefExpression>();
		return IsArgumentReference(column) || column.MacroParameter().IsValid() ||
		       ResolveColumn(column, 0, false).found;
	}
	default:
		break;
	}
	bool resolves = true;
	ParsedExpressionIterator::EnumerateChildren(
	    argument, [&](ParsedExpression &child) { resolves = resolves && ResolvesInScope(child); });
	return resolves;
}

void ExpressionBinder::LiftCallerExpressions(std::unique_ptr<ParsedExpression> &expr, idx_t depth) {
	switch (expr->GetExpressionClass()) {
	case ExpressionClass::SUBQUERY:
		return;
	case ExpressionClass::WINDOW:
		break;
	case ExpressionClass::FUNCTION:
		if (LookupMacroFunction(expr->Cast<FunctionExpression>()).kind == MacroFunctionKind::SET_RETURNING) {
			break;
		}
		[[fallthrough]];
	default:
		if (!MatchesGroup(*expr)) {
			ParsedExpressionIterator::EnumerateChildren(
			    *expr, [&](std::unique_ptr<ParsedExpression> &child) { LiftCallerExpressions(child, depth); });
			return;
		}
		break;
	}
	ErrorData error;
	auto bound = BindSubqueryArgument(*expr, depth, error);
	if (!bound) {
		error.Throw();
	}
	auto &bound_arguments = binder.global_binder_state->bound_macro_arguments;
	Identifier name(absl::StrCat("0_macro_bound_", bound_arguments.size()));
	bound_arguments.emplace(name, BoundMacroArgument {std::move(bound), *this});
	expr = ColumnRefExpression::MacroArgument(std::move(name));
}

std::unique_ptr<Expression> ExpressionBinder::BindSubqueryArgument(const ParsedExpression &argument, idx_t depth,
                                                              ErrorData &error) {
	const bool binding_argument = binding_subquery_argument;
	binding_subquery_argument = true;
	absl::Cleanup restore = [&] {
		binding_subquery_argument = binding_argument;
	};
	auto parsed = argument.Copy();
	return BindChild(parsed, depth, error);
}

std::unique_ptr<Expression> ExpressionBinder::BindAggregateInput(const ParsedExpression &input, idx_t depth,
                                                            ErrorData &error) {
	return BindSubqueryArgument(input, depth, error);
}

void ExpressionBinder::BindInCaller(std::unique_ptr<ParsedExpression> &expr, idx_t depth, bool aggregated) {
	if (!expr || BindsAnywhere(*expr)) {
		return;
	}
	ErrorData error;
	auto bound = aggregated ? BindAggregateInput(*expr, depth, error) : BindSubqueryArgument(*expr, depth, error);
	if (!bound) {
		error.Throw();
	}
	auto &bound_arguments = binder.global_binder_state->bound_macro_arguments;
	Identifier name(absl::StrCat("0_macro_bound_", bound_arguments.size()));
	bound_arguments.emplace(name, BoundMacroArgument {std::move(bound), *this});
	expr = ColumnRefExpression::MacroArgument(std::move(name));
}

bool ExpressionBinder::BindsAnywhere(const ParsedExpression &argument) {
	switch (argument.GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF:
		return IsArgumentReference(argument.Cast<ColumnRefExpression>());
	case ExpressionClass::CONSTANT:
	case ExpressionClass::PARAMETER:
	case ExpressionClass::LAMBDA_REF:
	case ExpressionClass::DEFAULT:
	case ExpressionClass::CAST:
	case ExpressionClass::COLLATE:
	case ExpressionClass::COMPARISON:
	case ExpressionClass::CONJUNCTION:
	case ExpressionClass::OPERATOR:
	case ExpressionClass::BETWEEN:
	case ExpressionClass::CASE:
		break;
	default:
		return false;
	}
	bool anywhere = true;
	ParsedExpressionIterator::EnumerateChildren(
	    argument, [&](const ParsedExpression &child) { anywhere = anywhere && BindsAnywhere(child); });
	return anywhere;
}

bool ExpressionBinder::BindAnywhere(const std::vector<std::unique_ptr<ParsedExpression>> &arguments) {
	return absl::c_all_of(arguments,
	                      [&](const std::unique_ptr<ParsedExpression> &argument) { return BindsAnywhere(*argument); });
}

void ExpressionBinder::FoldArguments(std::vector<std::unique_ptr<ParsedExpression>> &arguments) {
	for (auto &argument : arguments) {
		if (BindsAnywhere(*argument) || argument->HasParameter() || !argument->IsScalar()) {
			continue;
		}
		ErrorData error;
		auto bound = BindSubqueryArgument(*argument, 0, error);
		Value value;
		if (bound && bound->IsFoldable() &&
		    !TypeVisitor::Contains(bound->GetReturnType(), [](const LogicalType &type) { return type.HasAlias(); }) &&
		    ExpressionExecutor::TryEvaluateFoldable(context, *bound, value, MAX_ARGUMENT_LITERAL_SIZE)) {
			argument = ConstantExpression::FromValue(value);
		}
	}
}

std::unique_ptr<TableRef> ExpressionBinder::LiftArguments(const Identifier &alias, const MacroFunction &overload,
                                                     idx_t positional, DummyBinding &binding,
                                                     std::vector<std::unique_ptr<ParsedExpression>> &arguments,
                                                     std::vector<FunctionArgument> &call_arguments) {
	auto &names = binding.GetColumnNames();
	std::vector<Identifier> value_names;
	std::vector<std::unique_ptr<ParsedExpression>> values;
	for (idx_t i = 0; i < arguments.size(); i++) {
		value_names.emplace_back(absl::StrCat("0_", names[i].GetIdentifierName()));
		auto value = std::move(arguments[i]);
		for (idx_t parameter = 0; parameter < overload.types.size(); parameter++) {
			if (overload.parameters[parameter]->Cast<ColumnRefExpression>().GetColumnName() == names[i] &&
			    overload.types[parameter].id() != LogicalTypeId::UNKNOWN) {
				value = std::make_unique<CastExpression>(overload.types[parameter], std::move(value));
			}
		}
		values.push_back(std::move(value));
		auto column = ColumnRefExpression::MacroArgument(value_names.back(), alias);
		if (i < positional) {
			call_arguments.emplace_back(std::move(column));
		} else {
			call_arguments.emplace_back(names[i], std::move(column));
		}
	}
	return ValuesTable(alias, value_names, std::move(values));
}

std::unique_ptr<TableRef> ExpressionBinder::BindTableMacroArguments(QueryNode &body, DummyBinding &binding,
                                                               std::vector<std::unique_ptr<ParsedExpression>> &arguments) {
	auto &names = binding.GetColumnNames();
	MacroBodyUse use;
	for (auto &name : names) {
		use.parameters[name];
	}
	std::vector<identifier_set_t> lambda_params;
	ParsedExpressionIterator::EnumerateQueryNodeChildren(body, [&](std::unique_ptr<ParsedExpression> &child) {
		AnalyzeMacroBody(*child, true, false, false, lambda_params, binding, use);
	});
	const Identifier alias(
	    absl::StrCat(DummyBinding::VALUES_NAME, binder.global_binder_state->shared_macro_arguments++));
	std::vector<Identifier> value_names;
	std::vector<std::unique_ptr<ParsedExpression>> values;
	for (idx_t i = 0; i < arguments.size(); i++) {
		auto &argument = arguments[i];
		if (use.parameters[names[i]].references < 2 || argument->HasParameter() || IsTrivialMacroArgument(*argument)) {
			continue;
		}
		auto parsed = argument->Copy();
		ErrorData error;
		auto bound = BindChild(parsed, 0, error);
		if (!bound) {
			continue;
		}
		Value value;
		if (bound->IsFoldable() &&
		    !TypeVisitor::Contains(bound->GetReturnType(), [](const LogicalType &type) { return type.HasAlias(); }) &&
		    ExpressionExecutor::TryEvaluateFoldable(context, *bound, value, MAX_ARGUMENT_LITERAL_SIZE)) {
			argument = ConstantExpression::FromValue(value);
			continue;
		}
		value_names.emplace_back(absl::StrCat("0_", names[i].GetIdentifierName()));
		values.push_back(std::move(argument));
		argument = ColumnRefExpression::MacroArgument(value_names.back(), alias);
	}
	if (values.empty()) {
		return nullptr;
	}
	return ValuesTable(alias, value_names, std::move(values));
}

std::unique_ptr<Expression> ExpressionBinder::BindMacroArgument(const BoundMacroArgument &argument) {
	auto result = argument.expression->Copy();
	for (idx_t scope = 1; scope < ScopeCount(); scope++) {
		if (&ScopeAt(scope) == argument.owner.get()) {
			ShiftCorrelation(*result, scope);
			ExtractCorrelatedExpressions(binder, *result);
			break;
		}
	}
	return result;
}

void ExpressionBinder::ExpandSubqueryArguments(DummyBinding &binding, std::vector<std::unique_ptr<ParsedExpression>> &arguments,
                                               const std::vector<bool> &bound_once, std::unique_ptr<ParsedExpression> &expr,
                                               bool sql_function, optional_ptr<const ExpressionBinder> caller) {
	const Identifier alias(
	    absl::StrCat(DummyBinding::VALUES_NAME, binder.global_binder_state->shared_macro_arguments++));
	auto &names = binding.GetColumnNames();
	std::vector<Identifier> value_names;
	std::vector<std::unique_ptr<ParsedExpression>> values;
	for (idx_t i = 0; i < arguments.size(); i++) {
		if (!bound_once[i]) {
			continue;
		}
		value_names.emplace_back(absl::StrCat("0_", names[i].GetIdentifierName()));
		values.push_back(std::move(arguments[i]));
		arguments[i] = ColumnRefExpression::MacroArgument(value_names.back(), alias);
	}
	macro_binding = &binding;
	std::vector<identifier_set_t> lambda_params;
	MacroCall call {caller, {}};
	ReplaceMacroParameters(expr, lambda_params, call);
	if (expr->GetExpressionClass() == ExpressionClass::SUBQUERY) {
		auto &subquery = expr->Cast<SubqueryExpression>();
		const auto subquery_type = subquery.GetSubqueryType();
		if (subquery_type == SubqueryType::SCALAR || subquery_type == SubqueryType::EXISTS) {
			AddSqlFunctionParameters(expr, alias, value_names, std::move(values), sql_function);
			return;
		}
	}
	auto node = std::make_unique<SelectNode>();
	node->select_list.push_back(std::move(expr));
	node->from_table = ValuesTable(alias, value_names, std::move(values));
	auto statement = std::make_unique<SelectStatement>();
	statement->node = std::move(node);
	auto subquery = std::make_unique<SubqueryExpression>();
	subquery->GetSubqueryTypeMutable() = SubqueryType::SCALAR;
	subquery->SubqueryMutable() = std::move(statement);
	subquery->SetPerCall();
	expr = std::move(subquery);
}

void ExpressionBinder::AddSqlFunctionParameters(std::unique_ptr<ParsedExpression> &expr, const Identifier &alias,
                                                const std::vector<Identifier> &names,
                                                std::vector<std::unique_ptr<ParsedExpression>> arguments, bool sql_function) {
	auto has_limit = [](const QueryNode &query) {
		return absl::c_any_of(query.modifiers, [](const std::unique_ptr<ResultModifier> &modifier) {
			return modifier->type == ResultModifierType::LIMIT_MODIFIER;
		});
	};
	auto add_limit = [](QueryNode &query) {
		auto limit = std::make_unique<LimitModifier>();
		limit->limit = ConstantExpression::Integer(1);
		query.modifiers.push_back(std::move(limit));
	};
	auto wrap = [](std::unique_ptr<QueryNode> &query) -> SelectNode & {
		auto inner = std::make_unique<SelectStatement>();
		inner->node = std::move(query);
		auto wrapper = std::make_unique<SelectNode>();
		wrapper->select_list.push_back(std::make_unique<StarExpression>());
		wrapper->from_table = std::make_unique<SubqueryRef>(std::move(inner));
		auto &result = *wrapper;
		query = std::move(wrapper);
		return result;
	};
	auto &body = expr->Cast<SubqueryExpression>().SubqueryMutable()->node;
	bool first_row = !sql_function;
	if (body->type != QueryNodeType::SELECT_NODE) {
		if (sql_function && !has_limit(*body)) {
			add_limit(*body);
			first_row = true;
		}
		wrap(body);
	}
	auto &node = body->Cast<SelectNode>();
	const bool from_parameters_only = !node.from_table || node.from_table->type == TableReferenceType::EMPTY_FROM;
	if (!first_row && !ReturnsAtMostOneRow(node, from_parameters_only)) {
		if (has_limit(node)) {
			wrap(body);
		}
		add_limit(*body);
	}
	if (arguments.empty()) {
		return;
	}
	auto parameters_ref = ValuesTable(alias, names, std::move(arguments));
	auto exclude_parameters = [&](SelectNode &select) {
		for (auto &item : select.select_list) {
			if (item->GetExpressionClass() != ExpressionClass::STAR) {
				continue;
			}
			auto &star = item->Cast<StarExpression>();
			if (!star.RelationName().empty()) {
				continue;
			}
			for (auto &name : names) {
				star.ExcludeListMutable().insert(QualifiedColumnName(alias, name));
			}
		}
	};
	bool outside = MayAggregate(node);
	auto is_parameter = [&](const ColumnRefExpression &column) {
		auto &column_names = column.ColumnNames();
		return column_names.size() > 1 && column_names[column_names.size() - 2] == alias;
	};
	auto find_parameters = [&](std::unique_ptr<ParsedExpression> &child) {
		outside = outside || ReferencesColumn(child, [&](const ColumnRefExpression &column) {
			          if (!column.MacroParameter().IsValid()) {
				          return is_parameter(column);
			          }
			          auto &argument =
			              *binder.global_binder_state->macro_parameters[column.MacroParameter().GetIndex()].argument;
			          return argument.GetExpressionClass() == ExpressionClass::COLUMN_REF &&
			                 is_parameter(argument.Cast<ColumnRefExpression>());
		          });
	};
	for (auto &cte : node.cte_map.map) {
		ParsedExpressionIterator::EnumerateQueryNodeChildren(*cte.second->query_node, find_parameters);
	}
	if (!from_parameters_only) {
		ParsedExpressionIterator::EnumerateTableRefChildren(*node.from_table, find_parameters);
	}
	if (outside) {
		auto &wrapper = wrap(body);
		exclude_parameters(wrapper);
		auto join = std::make_unique<JoinRef>(JoinRefType::CROSS);
		join->left = std::move(parameters_ref);
		join->right = std::move(wrapper.from_table);
		wrapper.from_table = std::move(join);
		return;
	}
	exclude_parameters(node);
	if (from_parameters_only) {
		node.from_table = std::move(parameters_ref);
		return;
	}
	auto join = std::make_unique<JoinRef>(JoinRefType::CROSS);
	join->left = std::move(parameters_ref);
	join->right = std::move(node.from_table);
	node.from_table = std::move(join);
}

bool ExpressionBinder::MayAggregate(SelectNode &node) {
	if (!node.groups.group_expressions.empty() || !node.groups.grouping_sets.empty() || node.having ||
	    node.aggregate_handling != AggregateHandling::STANDARD_HANDLING) {
		return true;
	}
	bool found = false;
	std::function<void(ParsedExpression &)> visit = [&](ParsedExpression &expr) {
		switch (expr.GetExpressionClass()) {
		case ExpressionClass::SUBQUERY:
			found = true;
			return;
		case ExpressionClass::FUNCTION: {
			auto lookup = LookupMacroFunction(expr.Cast<FunctionExpression>());
			if (lookup.kind == MacroFunctionKind::AGGREGATE || lookup.kind == MacroFunctionKind::SET_RETURNING ||
			    lookup.kind == MacroFunctionKind::OTHER) {
				found = true;
				return;
			}
			if (lookup.kind == MacroFunctionKind::MACRO) {
				for (auto &overload : lookup.macro->macros) {
					found =
					    found ||
					    !GetMacroBodyUse(overload->Cast<ScalarMacroFunction>(), lookup.macro->name).level_independent;
				}
			}
			break;
		}
		default:
			break;
		}
		if (!found) {
			ParsedExpressionIterator::EnumerateChildren(expr, visit);
		}
	};
	for (auto &item : node.select_list) {
		visit(*item);
	}
	if (node.qualify) {
		visit(*node.qualify);
	}
	ParsedExpressionIterator::EnumerateQueryNodeModifiers(node,
	                                                      [&](std::unique_ptr<ParsedExpression> &child) { visit(*child); });
	return found;
}

ScalarMacroFunction &ExpressionBinder::UnfoldMacroExpression(FunctionExpression &function,
                                                             ScalarMacroCatalogEntry &macro_func,
                                                             std::unique_ptr<ParsedExpression> &expr, idx_t depth,
                                                             std::vector<std::unique_ptr<Expression>> &shared_arguments,
                                                             bool &probed, optional_ptr<const RoleAccess> &body_role,
                                                             bool &body_search_path) {
	for (auto &argument : function.GetArgumentsMutable()) {
		ResolvePositionalReferences(argument.GetExpressionMutable(), binder.bind_context);
	}
	// validate the arguments and separate positional and default arguments
	std::vector<std::unique_ptr<ParsedExpression>> positional_arguments;
	InsertionOrderPreservingMap<std::unique_ptr<ParsedExpression>, Identifier, identifier_map_t<idx_t>> named_arguments;
	const bool binds_values =
	    binder.GetBindingMode() == BindingMode::STANDARD_BINDING || binder.GetBindingMode() == BindingMode::PREPARE;
	const bool can_bind_arguments = expr->GetExpressionClass() != ExpressionClass::WINDOW && binds_values;
	MacroBoundArguments bound_arguments;
	std::vector<std::optional<MacroArgumentScan>> scans(function.GetArguments().size());
	if (can_bind_arguments) {
		bound_arguments.bind_in_place = MacroArgumentsBindInPlace(function, macro_func, scans);
	}
	const bool binding_argument = binding_subquery_argument;
	binding_subquery_argument =
	    binding_argument ||
	    (can_bind_arguments && absl::c_any_of(macro_func.macros, [&](const std::unique_ptr<MacroFunction> &macro) {
		     auto &overload = macro->Cast<ScalarMacroFunction>();
		     return overload.query_body || GetMacroBodyUse(overload, macro_func.name).subquery;
	     }));
	absl::Cleanup restore_binding_argument = [&] {
		binding_subquery_argument = binding_argument;
	};
	auto bind_result = MacroFunction::BindMacroFunction(
	    binder, macro_func, function, positional_arguments, named_arguments, depth, lambda_bindings,
	    can_bind_arguments ? this : nullptr, can_bind_arguments ? &bound_arguments : nullptr);
	std::move(restore_binding_argument).Invoke();
	if (!bind_result.error.empty()) {
		throw BinderException(*expr, bind_result.error);
	}
	auto &macro_def = macro_func.macros[bind_result.function_idx.GetIndex()]->Cast<ScalarMacroFunction>();
	if (macro_def.is_procedure) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
		                ERR_MSG(function.FunctionName().GetIdentifierName(),
		                        "() is a procedure\nHINT: To call a procedure, use CALL."),
		                CURSOR_POS(function.GetQueryLocation()));
	}
	const bool owned = PermissionsOf(macro_func).owner != 0;
	binder.Execute(macro_func, macro_def);
	const auto owner = owned && macro_def.security_definer
	                       ? optional_idx(macro_func.OverloadPermissions(macro_def).owner)
	                       : optional_idx();
	if (binder.global_binder_state->macro_type_probing && expr->GetExpressionClass() != ExpressionClass::WINDOW &&
	    HasExactResultType(macro_def)) {
		probed = true;
		return macro_def;
	}

	std::vector<std::unique_ptr<Expression>> prebound = std::move(bound_arguments.positional);
	prebound.resize(positional_arguments.size());
	for (auto &named : named_arguments) {
		auto bound = bound_arguments.named.find(named.first);
		prebound.push_back(bound == bound_arguments.named.end() ? nullptr : std::move(bound->second));
	}
	auto new_macro_binding =
	    MacroFunction::CreateDummyBinding(macro_def, macro_func.name, positional_arguments, named_arguments);
	scans.resize(positional_arguments.size());

	const auto query_location = function.GetQueryLocation();
	// replace current expression with stored macro expression
	// special case: If this is a window function, then we need to return a window expression
	const bool is_window = expr->GetExpressionClass() == ExpressionClass::WINDOW;
	const bool own_search_path = binder.OwnsSearchPath(macro_def.config, macro_func.ParentCatalog(), owner);
	if (is_window && (owner.IsValid() || own_search_path)) {
		auto &window = expr->Cast<WindowExpression>();
		for (auto &argument : positional_arguments) {
			BindInCaller(argument, depth, false);
		}
		for (auto &partition : window.PartitionsMutable()) {
			BindInCaller(partition, depth, false);
		}
		for (auto &order : window.OrderByMutable()) {
			BindInCaller(order.expression, depth, false);
		}
		for (auto &order : window.ArgOrdersMutable()) {
			BindInCaller(order.expression, depth, false);
		}
		BindInCaller(window.FilterMutable(), depth, false);
		BindInCaller(window.StartExprMutable(), depth, false);
		BindInCaller(window.EndExprMutable(), depth, false);
		body_role = owner.IsValid() ? &binder.FunctionBodyRole(owner, macro_func) : nullptr;
		body_search_path = own_search_path;
	}
	const bool distinct = !is_window && function.Distinct();
	optional_ptr<const MacroBodyUse> use;
	if (!is_window && binds_values) {
		use = GetMacroBodyUse(macro_def, macro_func.name);
	}
	bool inline_body = use && use->select_item;
	for (idx_t i = 0; inline_body && i < positional_arguments.size(); i++) {
		auto &scan = ScanMacroArgument(*positional_arguments[i], scans[i]);
		inline_body = !scan.blocked && !scan.set_returning;
	}
	std::unique_ptr<ParsedExpression> filter;
	std::unique_ptr<OrderModifier> order_by;
	Identifier function_name;
	if (is_window) {
		UnfoldWindowMacroExpression(expr, macro_def);
	} else {
		filter = std::move(function.FilterMutable());
		order_by = std::move(function.OrderByMutable());
		function_name = function.FunctionName();
		if (inline_body) {
			expr = use->select_item->Copy();
			expr->ClearAlias();
		} else {
			expr = macro_def.expression->Copy();
		}
		ParsedExpressionIterator::VisitExpressionClassMutable(
		    *expr, ExpressionClass::SUBQUERY,
		    [](ParsedExpression &subquery) { subquery.Cast<SubqueryExpression>().SetPerCall(); });
	}
	const bool ordered = order_by && !order_by->orders.empty();
	const bool call_modifiers = distinct || filter || ordered;
	auto modifiers_error = [&]() {
		return SQL_ERROR_DATA(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
		                      ERR_MSG("Function ", SQLQuotedIdentifier::ToString(function_name), " is a ",
		                              CatalogTypeToString(CatalogType::MACRO_ENTRY),
		                              ". \"DISTINCT\", \"FILTER\", and \"ORDER BY\" are only applicable to window and "
		                              "aggregate functions."));
	};

	// qualify only the macro parameters with a new empty binder that only knows the macro binding
	auto dummy_binder = Binder::CreateBinder(context);
	dummy_binder->macro_binding = new_macro_binding.get();
	ExpressionBinder::QualifyColumnNames(*dummy_binder, expr);

	if ((owner.IsValid() || own_search_path) && call_modifiers) {
		if (!use) {
			THROW_SQL_ERROR_FROM_DATA(modifiers_error());
		}
		auto &names = new_macro_binding->GetColumnNames();
		for (idx_t i = 0; i < positional_arguments.size(); i++) {
			auto parameter = use->parameters.find(names[i]);
			const bool aggregated = parameter != use->parameters.end() && parameter->second.caller_aggregated;
			if (aggregated && parameter->second.caller_plain) {
				THROW_SQL_ERROR_FROM_DATA(modifiers_error());
			}
			BindInCaller(positional_arguments[i], depth, aggregated);
		}
		BindInCaller(filter, depth, true);
		for (idx_t i = 0; ordered && i < order_by->orders.size(); i++) {
			BindInCaller(order_by->orders[i].expression, depth, true);
		}
		body_role = owner.IsValid() ? &binder.FunctionBodyRole(owner, macro_func) : nullptr;
		body_search_path = own_search_path;
	}
	optional_ptr<const RoleAccess> role;
	if (owned && use && !call_modifiers && !duckdb::Role(context).IsSystem()) {
		role = &binder.FunctionBodyRole(owner, macro_func);
		if (role.get() == &binder.ActsAs() && role.get() == &binder.Role() && !(owner.IsValid() && use->is_volatile)) {
			role = nullptr;
		}
	}

	std::vector<std::string> shared_names;
	std::vector<std::unique_ptr<ParsedExpression>> shared_parsed;
	if (use && !call_modifiers &&
	    (role || own_search_path || macro_def.query_body || use->subquery || ContainsSubquery(*expr))) {
		auto values = BindSubqueryBodyArguments(*use, *new_macro_binding, positional_arguments, scans, prebound, depth);
		if ((role || own_search_path) && !BindAnywhere(positional_arguments)) {
			const Identifier alias(
			    absl::StrCat(DummyBinding::VALUES_NAME, binder.global_binder_state->shared_macro_arguments++));
			expr = CallOverArgumentValues(alias, macro_func, macro_def,
			                              positional_arguments.size() - named_arguments.size(), *new_macro_binding,
			                              positional_arguments);
			return macro_def;
		}
		body_role = role;
		body_search_path = own_search_path;
		if (macro_def.query_body || absl::c_linear_search(values, true)) {
			ExpandSubqueryArguments(*new_macro_binding, positional_arguments, values, expr, macro_def.query_body, this);
			return macro_def;
		}
	} else if (use) {
		const bool can_share = (!use->select_item || inline_body) && use->lambda_body;
		auto &names = new_macro_binding->GetColumnNames();
		std::vector<idx_t> shared_positions;
		for (idx_t i = 0; i < positional_arguments.size(); i++) {
			auto &argument = positional_arguments[i];
			auto parameter = use->parameters.find(names[i]);
			D_ASSERT(parameter != use->parameters.end());
			const bool prebound_argument = i < prebound.size() && prebound[i];
			if (parameter->second.references == 0 || (parameter->second.references == 1 && !prebound_argument) ||
			    IsTrivialMacroArgument(*argument)) {
				continue;
			}
			auto &scan = ScanMacroArgument(*argument, scans[i]);
			if (scan.blocked || scan.set_returning) {
				continue;
			}
			const bool uncaptured = absl::c_none_of(
			    scan.names, [&](const Identifier &name) { return parameter->second.lambda_names.count(name) > 0; });
			const bool share = can_share && parameter->second.shareable && uncaptured;
			if (!share && !scan.constant && !prebound_argument) {
				continue;
			}
			auto parsed = argument->Copy();
			ErrorData error;
			std::unique_ptr<Expression> bound;
			if (prebound_argument) {
				bound = std::move(prebound[i]);
			} else {
				bound = BindChild(parsed, depth, error);
			}
			if (!bound || (scan.has_parameter && bound->GetReturnType().id() == LogicalTypeId::UNKNOWN)) {
				continue;
			}
			if (bound->IsFoldable() && !TypeVisitor::Contains(bound->GetReturnType(), [](const LogicalType &type) {
				    return type.HasAlias();
			    })) {
				Value value;
				if (ExpressionExecutor::TryEvaluateFoldable(context, *bound, value, MAX_ARGUMENT_LITERAL_SIZE)) {
					argument = ConstantExpression::FromValue(value);
					continue;
				}
			}
			if (!share) {
				if (prebound_argument && (!use->select_item || inline_body) && parameter->second.shareable &&
				    uncaptured && scan.lambda_body) {
					auto &reused = binder.global_binder_state->bound_macro_arguments;
					Identifier name(absl::StrCat("0_macro_bound_", reused.size()));
					reused.emplace(name, BoundMacroArgument {std::move(bound), *this});
					argument = ColumnRefExpression::MacroArgument(std::move(name));
				}
				continue;
			}
			shared_positions.push_back(i);
			shared_parsed.push_back(std::move(parsed));
			shared_arguments.push_back(std::move(bound));
		}
		for (idx_t i = 0; i < positional_arguments.size() && !shared_positions.empty(); i++) {
			auto parameter = use->parameters.find(names[i]);
			D_ASSERT(parameter != use->parameters.end());
			auto &argument = positional_arguments[i];
			if (parameter->second.references == 0 || IsTrivialMacroArgument(*argument) ||
			    absl::c_linear_search(shared_positions, i)) {
				continue;
			}
			auto &scan = ScanMacroArgument(*argument, scans[i]);
			if (scan.lambda_body) {
				continue;
			}
			const bool uncaptured = absl::c_none_of(
			    scan.names, [&](const Identifier &name) { return parameter->second.lambda_names.count(name) > 0; });
			std::unique_ptr<Expression> bound;
			auto parsed = argument->Copy();
			if (!scan.blocked && !scan.set_returning && parameter->second.shareable && uncaptured) {
				ErrorData error;
				bound = BindChild(parsed, depth, error);
			}
			if (!bound) {
				shared_positions.clear();
				shared_parsed.clear();
				shared_arguments.clear();
				break;
			}
			shared_positions.push_back(i);
			shared_parsed.push_back(std::move(parsed));
			shared_arguments.push_back(std::move(bound));
		}
		const auto lambda_depth = lambda_bindings ? lambda_bindings->size() : 0;
		for (auto i : shared_positions) {
			auto name = absl::StrCat("0_macro_argument_", lambda_depth, "_", shared_names.size());
			positional_arguments[i] = std::make_unique<ColumnRefExpression>(Identifier(name));
			shared_names.push_back(std::move(name));
		}
	}

	if (macro_def.query_body && !is_window) {
		if (call_modifiers) {
			THROW_SQL_ERROR_FROM_DATA(modifiers_error());
		}
		D_ASSERT(shared_names.empty());
		ExpandSqlFunctionBody(*new_macro_binding, positional_arguments, expr, this);
		return macro_def;
	}

	// now replace the parameters
	macro_binding = new_macro_binding.get();
	std::vector<identifier_set_t> lambda_params;
	MacroCall call {this, {}};
	ReplaceMacroParameters(expr, lambda_params, call);
	if (call_modifiers) {
		std::vector<std::reference_wrapper<std::unique_ptr<ParsedExpression>>> aggregates;
		FindAggregateExprs(expr, aggregates);
		if (aggregates.empty() || (distinct && aggregates.size() != 1)) {
			THROW_SQL_ERROR_FROM_DATA(modifiers_error());
		}
		for (auto &aggregate : aggregates) {
			auto &target = aggregate.get()->Cast<FunctionExpression>();
			target.DistinctMutable() = target.Distinct() || distinct;
			if (filter) {
				auto combined = filter->Copy();
				if (target.Filter()) {
					combined = std::make_unique<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND,
					                                            std::move(target.FilterMutable()), std::move(combined));
				}
				target.FilterMutable() = std::move(combined);
			}
			if (ordered) {
				auto prefix = order_by->Copy();
				auto &call_orders = prefix->Cast<OrderModifier>().orders;
				auto &orders = target.OrderByMutable()->orders;
				orders.insert(orders.begin(), std::make_move_iterator(call_orders.begin()),
				              std::make_move_iterator(call_orders.end()));
			}
		}
	}
	if (shared_names.empty()) {
		return macro_def;
	}
	binder.global_binder_state->shared_macro_arguments += shared_names.size();
	auto alias = expr->GetAlias();
	std::vector<std::unique_ptr<ParsedExpression>> invoke_arguments;
	invoke_arguments.reserve(shared_parsed.size() + 1);
	invoke_arguments.push_back(std::make_unique<LambdaExpression>(std::move(shared_names), std::move(expr)));
	for (auto &argument : shared_parsed) {
		invoke_arguments.push_back(std::move(argument));
	}
	auto invoke = std::make_unique<FunctionExpression>("invoke", std::move(invoke_arguments));
	invoke->BuiltinMutable() = true;
	expr = std::move(invoke);
	expr->SetAlias(std::move(alias));
	expr->SetQueryLocation(query_location);
	return macro_def;
}

BindResult ExpressionBinder::BindMacro(FunctionExpression &function, ScalarMacroCatalogEntry &macro_func, idx_t depth,
                                       std::unique_ptr<ParsedExpression> &expr) {
	const bool constant_candidate = function.GetArguments().empty() &&
	                                expr->GetExpressionClass() == ExpressionClass::FUNCTION &&
	                                (binder.acting.unchecked || !binder.acting.current_user);
	auto &constant_macros = binder.acting.unchecked ? binder.global_binder_state->unchecked_constant_macros
	                                                : binder.global_binder_state->constant_macros;
	const std::pair<const ScalarMacroCatalogEntry *, const RoleAccess *> constant_key {&macro_func, &binder.Role()};
	if (constant_candidate) {
		auto constant = constant_macros.find(constant_key);
		if (constant != constant_macros.end()) {
			return BindResult(std::make_unique<BoundConstantExpression>(constant->second));
		}
	}

	// unfold the macro expression
	std::vector<std::unique_ptr<Expression>> shared_arguments;
	bool probed = false;
	optional_ptr<const RoleAccess> body_role;
	bool body_search_path = false;
	auto &macro_def =
	    UnfoldMacroExpression(function, macro_func, expr, depth, shared_arguments, probed, body_role, body_search_path);
	if (probed) {
		return BindResult(std::make_unique<BoundReferenceExpression>(macro_def.ResultType(), 0));
	}
	BinderScope body(binder);
	binder.binds_function_body = body_role || body_search_path;
	if (body_role) {
		binder.BindAsFunctionBody(*body_role);
		binder.acting.security_definer |= macro_def.security_definer;
	}
	if (body_search_path) {
		body.UseFunctionSearchPath(macro_def.config, macro_func.ParentCatalog());
	}
	BindResult result;
	if (shared_arguments.empty()) {
		// bind the unfolded macro
		auto outer_lambda_bindings = lambda_bindings;
		absl::Cleanup restore_lambda_bindings = [&] {
			lambda_bindings = outer_lambda_bindings;
		};
		if (constant_candidate) {
			lambda_bindings = nullptr;
		}
		result = Bind(expr, depth);
	} else {
		auto &invoke = expr->Cast<FunctionExpression>();
		auto &invoke_entry =
		    binder
		        .GetBuiltinEntry(EntryLookupInfo(CatalogType::SCALAR_FUNCTION_ENTRY, invoke.GetQualifiedName()),
		                         OnEntryNotFound::THROW_EXCEPTION)
		        ->Cast<ScalarFunctionCatalogEntry>();
		std::vector<std::unique_ptr<Expression>> children;
		std::vector<LogicalType> child_types;
		children.reserve(shared_arguments.size() + 1);
		child_types.reserve(shared_arguments.size() + 1);
		children.push_back(nullptr);
		child_types.push_back(LogicalType::LAMBDA);
		for (auto &argument : shared_arguments) {
			child_types.push_back(argument->GetReturnType());
			children.push_back(std::move(argument));
		}
		auto &lambda = invoke.GetArgumentsMutable()[0].GetExpressionMutable()->Cast<LambdaExpression>();
		result =
		    BindLambdaFunction(invoke, invoke_entry, lambda, 0, std::move(children), std::move(child_types), depth);
	}
	if (result.HasError()) {
		return result;
	}
	if (body_role && macro_def.security_definer) {
		ExpressionIterator::EnumerateExpression(result.expression, [&](std::unique_ptr<Expression> &child) {
			if (child->GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY) {
				auto &plan = child->Cast<BoundSubqueryExpression>().SubqueryMutable().plan;
				plan = std::make_unique<LogicalSecureView>(macro_func.name.GetIdentifierName(), std::move(plan));
			}
		});
	}
	if (!macro_def.return_types.empty()) {
		auto declared = macro_def.ResultType();
		if (MacroFunction::ResultNeedsCast(result.expression->GetReturnType(), declared)) {
			result.expression = BoundCastExpression::AddCastToType(binder, std::move(result.expression), declared);
		}
	}
	if (constant_candidate && result.expression->IsFoldable() && !result.expression->IsVolatile()) {
		Value value;
		if (ExpressionExecutor::TryEvaluateFoldable(context, *result.expression, value)) {
			constant_macros.emplace(constant_key, value);
			return BindResult(std::make_unique<BoundConstantExpression>(std::move(value)));
		}
	}
	return result;
}

} // namespace duckdb
