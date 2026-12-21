#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/scalar_macro_catalog_entry.hpp"
#include "iresearch/catalog/permissions.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/subquery_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/limits.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/comparison_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/tableref/emptytableref.hpp"
#include "iresearch/parser/tableref/joinref.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"
#include "iresearch/catalog/catalog_entry/table_macro_catalog_entry.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/function/table_macro_function.hpp"
#include "iresearch/function/scalar_macro_function.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

std::unique_ptr<QueryNode> Binder::BindTableMacro(FunctionExpression &function, MacroCatalogEntry &macro_func, idx_t depth,
                                             optional_ptr<MacroFunction> &definition, BodyScope &scope) {
	// validate the arguments and separate positional and default arguments
	std::vector<std::unique_ptr<ParsedExpression>> positional_arguments;
	InsertionOrderPreservingMap<std::unique_ptr<ParsedExpression>, Identifier, identifier_map_t<idx_t>> named_arguments;

	auto bind_result =
	    MacroFunction::BindMacroFunction(*this, macro_func, function, positional_arguments, named_arguments, depth);
	if (!bind_result.error.empty()) {
		throw BinderException(function, bind_result.error);
	}
	auto &macro_def = *macro_func.macros[bind_result.function_idx.GetIndex()];
	definition = macro_def;
	if (macro_def.is_procedure && !allow_procedure_call) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
		                ERR_MSG(function.FunctionName().GetIdentifierName(),
		                        "() is a procedure\nHINT: To call a procedure, use CALL."),
		                CURSOR_POS(function.GetQueryLocation()));
	}
	if (!macro_def.is_procedure && allow_procedure_call &&
	    macro_func.ParentCatalog().Compatibility() == SqlCompatibility::POSTGRES) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
		                ERR_MSG(function.FunctionName().GetIdentifierName(),
		                        "() is not a procedure\nHINT: To call a function, use SELECT."),
		                CURSOR_POS(function.GetQueryLocation()));
	}
	const bool owned = PermissionsOf(macro_func).owner != 0;
	Execute(macro_func, macro_def);
	const auto owner = owned && macro_def.security_definer
	                       ? optional_idx(macro_func.OverloadPermissions(macro_def).owner)
	                       : optional_idx();
	optional_ptr<const RoleAccess> other_role;
	if (owned && !duckdb::Role(context).IsSystem()) {
		auto &role = FunctionBodyRole(owner, macro_func);
		if (&role != &ActsAs() || &role != &Role()) {
			other_role = &role;
		}
	}
	const bool own_search_path = OwnsSearchPath(macro_def.config, macro_func.ParentCatalog(), owner);
	const bool own_body = other_role || own_search_path;

	auto new_macro_binding =
	    MacroFunction::CreateDummyBinding(macro_def, macro_func.name, positional_arguments, named_arguments);
	new_macro_binding->arguments = &positional_arguments;

	// We need an ExpressionBinder so that we can call ExpressionBinder::ReplaceMacroParametersRecursive()
	auto eb = ExpressionBinder(*this, this->context);
	if (own_body) {
		eb.FoldArguments(positional_arguments);
	}
	if (own_body && !eb.BindAnywhere(positional_arguments)) {
		const Identifier alias(absl::StrCat(DummyBinding::VALUES_NAME, global_binder_state->shared_macro_arguments++));
		std::vector<FunctionArgument> call_arguments;
		auto join = std::make_unique<JoinRef>(JoinRefType::CROSS);
		join->left =
		    ExpressionBinder::LiftArguments(alias, macro_def, positional_arguments.size() - named_arguments.size(),
		                                    *new_macro_binding, positional_arguments, call_arguments);
		auto call = std::make_unique<TableFunctionRef>();
		call->function =
		    std::make_unique<FunctionExpression>(macro_func.GetQualifiedName(macro_func.name), std::move(call_arguments));
		call->alias = macro_func.name;
		join->right = std::move(call);
		auto select_node = std::make_unique<SelectNode>();
		select_node->select_list.push_back(std::make_unique<StarExpression>(macro_func.name));
		select_node->from_table = std::move(join);
		scope.lifted = true;
		return std::move(select_node);
	}
	scope.role = other_role;
	scope.search_path = own_search_path;

	eb.macro_binding = new_macro_binding.get();
	std::vector<identifier_set_t> lambda_params;
	optional_ptr<const ExpressionBinder> caller;
	if (HasEnclosingScope()) {
		caller = GetInnermostScope();
	}
	MacroCall call {caller, {}};

	std::unique_ptr<QueryNode> node;
	std::unique_ptr<TableRef> parameters;
	if (macro_def.type == MacroType::SCALAR_MACRO) {
		auto &scalar_macro = macro_def.Cast<ScalarMacroFunction>();
		auto expr = scalar_macro.expression->Copy();
		if (macro_def.return_names.size() > 1 && scalar_macro.query_body) {
			auto &record = expr->Cast<SubqueryExpression>().SubqueryMutable()->node->Cast<SelectNode>();
			auto first_row = std::make_unique<SelectNode>();
			first_row->select_list.emplace_back(std::make_unique<StarExpression>());
			first_row->from_table = std::move(record.from_table);
			auto limit = std::make_unique<LimitModifier>();
			limit->limit = ConstantExpression::Integer(1);
			first_row->modifiers.push_back(std::move(limit));
			auto first_row_statement = std::make_unique<SelectStatement>();
			first_row_statement->node = std::move(first_row);
			auto join = std::make_unique<JoinRef>();
			join->type = JoinType::LEFT;
			join->left = std::make_unique<EmptyTableRef>();
			join->right = std::make_unique<SubqueryRef>(std::move(first_row_statement));
			join->condition = ConstantExpression::Boolean(true);
			auto select_node = std::make_unique<SelectNode>();
			select_node->select_list.emplace_back(std::make_unique<StarExpression>());
			select_node->from_table = std::move(join);
			node = std::move(select_node);
		} else if (macro_def.return_names.size() > 1) {
			auto fields = std::make_unique<StarExpression>();
			fields->ExpressionMutable() = std::make_unique<CastExpression>(macro_def.ResultType(), std::move(expr));
			auto select_node = std::make_unique<SelectNode>();
			select_node->select_list.emplace_back(std::move(fields));
			select_node->from_table = std::make_unique<EmptyTableRef>();
			node = std::move(select_node);
		} else {
			auto select_node = std::make_unique<SelectNode>();
			if (scalar_macro.query_body) {
				eb.ExpandSqlFunctionBody(*new_macro_binding, positional_arguments, expr, caller);
			}
			expr->SetAlias(macro_def.return_names.empty() ? macro_func.name : Identifier(macro_def.return_names[0]));
			select_node->select_list.push_back(std::move(expr));
			select_node->from_table = std::make_unique<EmptyTableRef>();
			if (scalar_macro.query_body) {
				return std::move(select_node);
			}
			node = std::move(select_node);
		}
	} else {
		node = macro_def.Cast<TableMacroFunction>().query_node->Copy();
		if (!own_body) {
			parameters = eb.BindTableMacroArguments(*node, *new_macro_binding, positional_arguments);
		}
	}
	ParsedExpressionIterator::EnumerateQueryNodeChildren(*node, [&](std::unique_ptr<ParsedExpression> &child) {
		eb.ReplaceMacroParameters(child, lambda_params, call, true);
	});
	if (parameters) {
		const Identifier body_alias("0_macro_body");
		auto body = std::make_unique<SelectStatement>();
		body->node = std::move(node);
		auto join = std::make_unique<JoinRef>(JoinRefType::CROSS);
		join->left = std::move(parameters);
		join->right = std::make_unique<SubqueryRef>(std::move(body), body_alias);
		auto select_node = std::make_unique<SelectNode>();
		select_node->select_list.push_back(std::make_unique<StarExpression>(body_alias));
		select_node->from_table = std::move(join);
		node = std::move(select_node);
	}

	if (macro_def.type == MacroType::TABLE_MACRO && !macro_def.return_types.empty()) {
		auto body = std::make_unique<SelectStatement>();
		body->node = std::move(node);
		auto body_ref = std::make_unique<SubqueryRef>(std::move(body), macro_func.name);
		if (macro_def.return_names.empty()) {
			body_ref->column_name_alias.emplace_back(macro_func.name);
		}
		for (auto &name : macro_def.return_names) {
			body_ref->column_name_alias.emplace_back(name);
		}
		auto select_node = std::make_unique<SelectNode>();
		select_node->select_list.push_back(std::make_unique<StarExpression>());
		select_node->from_table = std::move(body_ref);
		node = std::move(select_node);
	}
	return node;
}

} // namespace duckdb
