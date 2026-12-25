#include "iresearch/planner/column_qualifier.hpp"

#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/lambda_expression.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/parser/expression/positional_reference_expression.hpp"
#include "iresearch/main/builtins.hpp"
#include "iresearch/planner/expression_binder/having_binder.hpp"
#include "iresearch/planner/planner_pass.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

#include <absl/algorithm/container.h>

namespace duckdb {

ColumnQualifier::ColumnQualifier(Binder &binder_p, optional_ptr<std::vector<DummyBinding>> lambda_bindings_p,
                                 optional_ptr<ColumnAliasBinder> alias_binder_p,
                                 optional_ptr<HavingBinder> having_binder_p)
    : binder(binder_p), lambda_bindings(lambda_bindings_p), alias_binder(alias_binder_p),
      having_binder(having_binder_p) {
}

static const case_insensitive_map_view_t<std::string_view> value_functions {
    {"current_catalog", "current_catalog"},
    {"current_date", "current_date"},
    {"current_schema", "current_schema"},
    {"current_role", "current_role"},
    {"current_time", "get_current_time"},
    {"current_timestamp", "get_current_timestamp"},
    {"current_user", "current_user"},
    {"localtime", "current_localtime"},
    {"localtimestamp", "current_localtimestamp"},
    {"session_user", "session_user"},
    {"user", "user"},
};

static std::string_view GetSQLValueFunctionName(const Identifier &column_name) {
	auto it = value_functions.find(column_name.GetIdentifierName());
	return it != value_functions.end() ? it->second : std::string_view {};
}

std::unique_ptr<ParsedExpression> Binder::GetSQLValueFunction(const Identifier &column_name) {
	PlannerPassInput input {context, *this};
	std::unique_ptr<ParsedExpression> result;
	auto result_type = BindBuiltinSQLValue(input, column_name.GetIdentifierName(), result);
	if (result_type == GetSQLValueFunctionReturnType::FINISH_BINDING || result) {
		return result;
	}

	auto value_function = GetSQLValueFunctionName(column_name);
	if (value_function.empty()) {
		return nullptr;
	}

	std::vector<std::unique_ptr<ParsedExpression>> children;
	return FunctionExpression::Builtin(Identifier(value_function), std::move(children));
}

std::unique_ptr<ParsedExpression> ColumnQualifier::CreateStructExtract(std::unique_ptr<ParsedExpression> base,
                                                                  const Identifier &field_name) {
	std::vector<std::unique_ptr<ParsedExpression>> children;
	children.push_back(std::move(base));
	children.push_back(ConstantExpression::String(field_name.GetIdentifierName()));
	auto extract_fun = std::make_unique<OperatorExpression>(ExpressionType::STRUCT_EXTRACT, std::move(children));
	return std::move(extract_fun);
}

// Interpret a reference "[qualifiers...].table" as "catalog + schema path" or as "schema path only".
static BindingAlias GetTableAlias(const std::vector<Identifier> &names, idx_t table_index, bool has_catalog) {
	const std::vector<Identifier> schema_path(names.begin() + has_catalog, names.begin() + table_index);
	return BindingAlias(has_catalog ? names[0] : Identifier(), schema_path, names[table_index]);
}

optional_ptr<Binding> ColumnQualifier::GetNamedTable(const ColumnRefExpression &col_ref) {
	D_ASSERT(!col_ref.ColumnNames().empty());

	// the whole reference names a table - try to interpret it as "[catalog.][schema path.]table"
	auto &names = col_ref.ColumnNames();
	const idx_t table_index = names.size() - 1;
	const bool has_catalog = table_index >= 1 && TableBindingExists(names, table_index, true);
	if (!has_catalog && !TableBindingExists(names, table_index, false)) {
		return nullptr;
	}
	ErrorData error;
	return binder.bind_context.GetBinding(GetTableAlias(names, table_index, has_catalog), error);
}

std::unique_ptr<ParsedExpression>
ColumnQualifier::QualifyFieldOfRow(OperatorExpression &extract, const std::vector<identifier_set_t> &lambda_params) {
	auto &children = extract.GetChildrenMutable();
	if (children[0]->GetExpressionType() != ExpressionType::COLUMN_REF ||
	    children[1]->GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
		return nullptr;
	}
	auto &row = children[0]->Cast<ColumnRefExpression>();
	if (LambdaExpression::IsLambdaParameter(lambda_params, row.GetName())) {
		return nullptr;
	}
	const Identifier field(children[1]->Cast<ConstantExpression>().GetLiteral().text);
	auto table = GetNamedTable(row);
	if (!table || !table->HasMatchingBinding(field)) {
		return nullptr;
	}
	ErrorData error;
	auto value = QualifyColumnName(row, error);
	if (!value || !value->Equals(*CreateStructPack(row))) {
		return nullptr;
	}
	binder.CheckRowRead(*table);
	return binder.bind_context.CreateColumnReference(table->GetBindingAlias(), field);
}

std::unique_ptr<ParsedExpression> ColumnQualifier::CreateStructPack(ColumnRefExpression &col_ref) {
	auto binding = GetNamedTable(col_ref);
	if (!binding) {
		return nullptr;
	}

	// We found the table, now create the struct_pack expression
	auto &column_names = binding->GetColumnNames();
	std::vector<FunctionArgument> child_expressions;
	child_expressions.reserve(column_names.size());
	for (const auto &column_name : column_names) {
		auto ref = binder.bind_context.CreateColumnReference(binding->GetBindingAlias(), column_name,
		                                                     ColumnBindType::DO_NOT_EXPAND_GENERATED_COLUMNS);
		child_expressions.emplace_back(column_name, std::move(ref));
	}
	return binder.bind_context.NullWithoutRow(
	    *binding, FunctionExpression::Builtin("struct_pack", std::move(child_expressions)));
}

std::unique_ptr<ParsedExpression> ColumnQualifier::QualifyColumnName(const ParsedExpression &expr,
                                                                const Identifier &column_name, ErrorData &error) {
	auto using_binding = binder.bind_context.GetUsingBinding(column_name);
	if (using_binding) {
		// we are referencing a USING column
		// check if we can refer to one of the base columns directly
		std::unique_ptr<Expression> expression;
		if (using_binding->primary.binding.IsSet()) {
			// we can! just assign the table name and re-bind
			return binder.bind_context.CreateColumnReference(using_binding->primary.binding,
			                                                 using_binding->primary.name);
		} else {
			// we cannot! we need to bind this as COALESCE between all the relevant columns
			auto coalesce = std::make_unique<OperatorExpression>(ExpressionType::OPERATOR_COALESCE);
			coalesce->GetChildrenMutable().reserve(using_binding->columns.size());
			for (auto &column : using_binding->columns) {
				coalesce->GetChildrenMutable().push_back(
				    std::make_unique<ColumnRefExpression>(column.name, column.binding));
			}
			return std::move(coalesce);
		}
	}

	const bool macro_parameter = expr.Cast<ColumnRefExpression>().MacroParameter().IsValid();
	if (!macro_parameter) {
		// try binding as a lambda parameter
		auto lambda_ref = LambdaRefExpression::FindMatchingBinding(lambda_bindings, column_name);
		if (lambda_ref) {
			return lambda_ref;
		}
	}

	auto table_binding = binder.bind_context.GetMatchingBinding(column_name, expr);
	if (table_binding) {
		return binder.bind_context.CreateColumnReference(table_binding->GetBindingAlias(), column_name);
	}
	if (!macro_parameter && binder.macro_binding && binder.macro_binding->HasMatchingBinding(column_name)) {
		return binder.bind_context.CreateColumnReference(binder.macro_binding->GetBindingAlias(), column_name);
	}

	// it's not, find candidates and error
	if (report_errors) {
		auto similar_bindings = binder.bind_context.GetSimilarBindings(column_name);
		error = ErrorData(BinderException::ColumnNotFound(column_name, similar_bindings));
	}
	return nullptr;
}

void ColumnQualifier::QualifyColumnNames(std::unique_ptr<ParsedExpression> &expr, std::vector<identifier_set_t> &lambda_params,
                                         const bool within_function_expression) {
	const auto replace_expr = [&](std::unique_ptr<ParsedExpression> new_expr) {
		if (!expr->GetAlias().empty()) {
			// Pre-existing aliases are added to the qualified column reference
			new_expr->SetAlias(expr->GetAlias());
		} else if (within_function_expression) {
			// Qualifying the column reference may add an alias, but this needs to be removed within function
			// expressions, because the alias here means a named parameter instead of a positional parameter
			new_expr->ClearAlias();
		}

		// replace the expression with the qualified column reference
		new_expr->SetQueryLocation(expr->GetQueryLocation());
		new_expr->SetNamedParameter(expr->IsNamedParameter());
		expr = std::move(new_expr);
	};
	bool next_within_function_expression = false;
	switch (expr->GetExpressionType()) {
	case ExpressionType::COLUMN_REF: {
		auto &col_ref = expr->Cast<ColumnRefExpression>();

		// don't qualify lambda parameters
		if (LambdaExpression::IsLambdaParameter(lambda_params, col_ref.GetName())) {
			return;
		}

		ErrorData error;
		if (auto new_expr = QualifyColumnName(col_ref, error)) {
			replace_expr(std::move(new_expr));
		}
		return;
	}
	case ExpressionType::STRUCT_EXTRACT: {
		if (auto field = QualifyFieldOfRow(expr->Cast<OperatorExpression>(), lambda_params)) {
			replace_expr(std::move(field));
			return;
		}
		break;
	}
	case ExpressionType::POSITIONAL_REFERENCE: {
		auto &ref = expr->Cast<PositionalReferenceExpression>();
		if (ref.GetAlias().empty() && !within_function_expression) {
			Identifier table_name, column_name;
			auto error = binder.bind_context.BindColumn(ref, table_name, column_name);
			if (error.empty()) {
				ref.SetAlias(column_name);
			}
		}
		break;
	}
	case ExpressionType::FUNCTION: {
		auto &function = expr->Cast<FunctionExpression>();
		if (!ExpressionBinder::IsUnnestFunction(function.FunctionName())) {
			QualifyFunction(function);
		}

		next_within_function_expression = true;
		break;
	}
	case ExpressionType::LAMBDA: {
		auto &lambda = expr->Cast<LambdaExpression>();
		lambda_params.push_back(lambda.ParameterNames());
		QualifyColumnNames(lambda.RightMutable(), lambda_params, true);
		lambda_params.pop_back();
		return;
	}
	default: // fall through
		break;
	}

	// recurse on the child expressions
	ParsedExpressionIterator::EnumerateChildren(*expr, [&](std::unique_ptr<ParsedExpression> &child) {
		QualifyColumnNames(child, lambda_params, next_within_function_expression);
	});
}

CatalogEntryLookup ColumnQualifier::QualifyFunction(FunctionExpression &function) {
	D_ASSERT(!ExpressionBinder::IsUnnestFunction(function.FunctionName()));
	// lookup the function in the catalog
	QueryErrorContext error_context(function.GetQueryLocation());
	CatalogEntryLookup found;
	if (function.IsBuiltin()) {
		found.entry = binder.GetBuiltinEntry(
		    EntryLookupInfo(CatalogType::SCALAR_FUNCTION_ENTRY, QualifiedName(function.FunctionName()), error_context),
		    OnEntryNotFound::RETURN_NULL);
		return found;
	}
	EntryLookupInfo function_lookup(CatalogType::SCALAR_FUNCTION_ENTRY, QualifiedName(function.FunctionName()),
	                                error_context);
	auto bound_name = binder.BindTableName(function.GetQualifiedName());
	if (function.GetQualifiedName().Path().size() == 2 && !bound_name.Catalog().empty()) {
		function.SetQualifiedName(bound_name);
	}
	found = binder.EntryRetriever().Find(
	    AclMode::NoRights, EntryLookupInfo(function_lookup, bound_name, function.PositionalArgumentCount()),
	    OnEntryNotFound::RETURN_NULL);
	if (found.entry) {
		// found the function - we are done
		return found;
	}
	// not a table function - check if the schema is set
	if (function.GetQualifiedName().Schema().empty()) {
		// schema is not set - leave it as-is
		return found;
	}
	// the schema is set - check if we can turn this the schema into a column ref
	// does this function exist in the system catalog?
	auto func = binder.GetCatalogEntry(
	    AclMode::NoRights,
	    EntryLookupInfo(function_lookup, QualifiedName(Identifier::InvalidCatalog(), Identifier::InvalidSchema(),
	                                                   function_lookup.GetEntryIdentifier())),
	    OnEntryNotFound::RETURN_NULL);
	if (!func) {
		// we could not find the function - bail
		return found;
	}
	// the function exists in the system catalog - turn this into a dot call
	ErrorData error;
	std::unique_ptr<ColumnRefExpression> colref;
	if (function.GetQualifiedName().Catalog().empty()) {
		colref = std::make_unique<ColumnRefExpression>(function.GetQualifiedName().Schema());
	} else {
		colref =
		    std::make_unique<ColumnRefExpression>(function.GetQualifiedName().Schema(), function.GetQualifiedName().Catalog());
	}
	auto new_colref = QualifyColumnName(*colref, error);
	if (!new_colref) {
		new_colref = std::move(colref);
	}
	new_colref->ClearAlias();
	// we can! transform this into a function call on the column
	// i.e. "x.lower()" becomes "lower(x)"
	function.GetArgumentsMutable().insert(function.GetArgumentsMutable().begin(), std::move(new_colref));
	function.SetQualifiedName(QualifiedName(function.GetQualifiedName().Name()));
	found.entry = func;
	return found;
}

std::unique_ptr<ParsedExpression> ColumnQualifier::QualifyColumnNameWithManyDotsInternal(ColumnRefExpression &col_ref,
                                                                                    ErrorData &error,
                                                                                    idx_t &struct_extract_start) {
	// two or more dots (i.e. "part1.part2.part3.part4...")
	// the reference can be qualified with an arbitrarily deep catalog/schema path, e.g.:
	// -> catalog.schema1.schema2...table.column.field...
	// -> schema1.schema2...table.column.field...
	// -> catalog.table.column.field...
	// -> table.column.field...
	// -> column.field...

	// we always prefer the most top-level view - i.e. we resolve the table as far to the right as possible (so the
	// leading components are treated as catalog/schema rather than column/struct fields), and within a given table
	// position we prefer treating the leading component as a catalog over a schema
	auto &names = col_ref.ColumnNames();
	// we could not find the column - remember the most specific error to return. In order of preference:
	//  2. the table qualification matched a binding, but it has no such column
	//  1. the table name matches a binding, but the catalog/schema qualification does not
	//  0. the shallowest "table.column" error (nothing matched)
	idx_t best_table_index = names.size() - 2;
	bool best_has_catalog = true;
	idx_t best_error_priority = 0;
	// try each possible table position, from the most-qualified (table furthest to the right) to the least
	for (idx_t table_index = names.size() - 2;; table_index--) {
		auto &column_name = names[table_index + 1];
		const bool name_exists = TableNameExists(names[table_index]);
		for (bool has_catalog = table_index >= 1;; has_catalog = false) {
			const bool binding_exists = name_exists && TableBindingExists(names, table_index, has_catalog);
			if (binding_exists || (table_index == 0 && binder.macro_binding)) {
				ErrorData attempt_error;
				auto binding = binder.GetMatchingBinding(GetTableAlias(names, table_index, has_catalog), column_name,
				                                         attempt_error);
				if (binding) {
					struct_extract_start = table_index + 2;
					return binder.bind_context.CreateColumnReference(binding->GetBindingAlias(), column_name);
				}
			}
			const idx_t priority = binding_exists ? 2 : name_exists ? 1 : 0;
			// prefer the first (most-qualified) error of the highest priority we have seen
			if (priority > best_error_priority) {
				best_table_index = table_index;
				best_has_catalog = has_catalog;
				best_error_priority = priority;
			}
			if (!has_catalog) {
				break;
			}
		}
		if (table_index == 0) {
			break;
		}
	}
	auto parameter = QualifyFunctionParameter(col_ref);
	if (parameter) {
		struct_extract_start = 2;
		return parameter;
	}
	// part1 could be a column
	ErrorData unused_error;
	auto result_expr = QualifyColumnName(col_ref, names[0], unused_error);
	if (result_expr) {
		// it is! add the struct extract calls
		struct_extract_start = 1;
		return result_expr;
	}
	auto struct_pack = CreateStructPack(col_ref);
	if (struct_pack) {
		return struct_pack;
	}

	// we could not find the column - return the most specific error we encountered
	binder.GetMatchingBinding(GetTableAlias(names, best_table_index, best_has_catalog), names[best_table_index + 1], error);
	return nullptr;
}

bool ColumnQualifier::TableNameExists(const Identifier &table_name) {
	for (const auto &binding_entry : binder.bind_context.GetBindingsList()) {
		if (binding_entry->GetBindingAlias().GetAlias() == table_name) {
			return true;
		}
	}
	return false;
}

bool ColumnQualifier::TableBindingExists(const std::vector<Identifier> &names, idx_t table_index, bool has_catalog) {
	const Identifier no_catalog;
	auto &catalog = has_catalog ? names[0] : no_catalog;
	const auto schema_path = std::span(names).subspan(has_catalog, table_index - has_catalog);
	return absl::c_any_of(binder.bind_context.GetBindingsList(), [&](const std::unique_ptr<Binding> &binding) {
		auto &alias = binding->GetBindingAlias();
		return alias.GetAlias() == names[table_index] && alias.MatchesQualification(catalog, schema_path);
	});
}

std::unique_ptr<ParsedExpression> ColumnQualifier::QualifyColumnNameWithManyDots(ColumnRefExpression &col_ref,
                                                                            ErrorData &error) {
	idx_t struct_extract_start = col_ref.ColumnNames().size();
	auto result_expr = QualifyColumnNameWithManyDotsInternal(col_ref, error, struct_extract_start);
	if (!result_expr) {
		return nullptr;
	}

	// create a struct extract with all remaining column names
	for (idx_t i = struct_extract_start; i < col_ref.ColumnNames().size(); i++) {
		result_expr = CreateStructExtract(std::move(result_expr), col_ref.ColumnNames()[i]);
	}

	return result_expr;
}

std::unique_ptr<ParsedExpression> ColumnQualifier::QualifyFunctionParameter(const ColumnRefExpression &col_ref) {
	auto &names = col_ref.ColumnNames();
	if (col_ref.MacroParameter().IsValid() || !binder.macro_binding || names[0] != binder.macro_binding->dummy_name ||
	    !binder.macro_binding->HasMatchingBinding(names[1])) {
		return nullptr;
	}
	return binder.bind_context.CreateColumnReference(binder.macro_binding->GetBindingAlias(), names[1]);
}

std::unique_ptr<ParsedExpression> ColumnQualifier::QualifyColumnName(ColumnRefExpression &colref, ErrorData &error) {
	if (colref.IsRowMarker()) {
		return binder.bind_context.GetMarkedBinding(colref) ? colref.Copy() : nullptr;
	}
	auto qualified_colref = QualifyColumnNameInternal(colref, error);
	const bool macro_parameter = colref.MacroParameter().IsValid();
	if (!qualified_colref) {
		if (alias_binder && !macro_parameter) {
			return alias_binder->ResolveAlias(colref);
		}
		return nullptr;
	}
	if (!having_binder || macro_parameter) {
		return qualified_colref;
	}
	auto group_index = having_binder->TryBindGroup(*qualified_colref);
	if (group_index.IsValid()) {
		return qualified_colref;
	}
	if (having_binder->column_alias_binder.DoesColumnAliasExist(colref)) {
		return nullptr;
	}
	return qualified_colref;
}

std::unique_ptr<ParsedExpression> ColumnQualifier::QualifyColumnNameInternal(ColumnRefExpression &col_ref,
                                                                        ErrorData &error) {
	if (!col_ref.IsQualified() && !col_ref.MacroParameter().IsValid()) {
		if (col_ref.IsMacroArgument()) {
			return col_ref.Copy();
		}
		// Try binding as a lambda parameter.
		auto lambda_ref = LambdaRefExpression::FindMatchingBinding(lambda_bindings, col_ref.GetColumnName());
		if (lambda_ref) {
			return lambda_ref;
		}
	}

	idx_t column_parts = col_ref.ColumnNames().size();

	// column names can have an arbitrary amount of dots
	// here is how the resolution works:
	if (column_parts == 1) {
		// no dots (i.e. "part1")
		// -> part1 refers to a column
		// check if we can qualify the column name with the table name
		auto qualified_col_ref = QualifyColumnName(col_ref, col_ref.GetColumnName(), error);
		if (qualified_col_ref) {
			// we could: return it
			return qualified_col_ref;
		}
		// we could not! Try creating an implicit struct_pack
		return CreateStructPack(col_ref);
	}

	if (column_parts == 2) {
		// one dot (i.e. "part1.part2")
		// EITHER:
		// -> part1 is a table, part2 is a column
		// -> part1 is a column, part2 is a property of that column (i.e. struct_extract)

		// first check if part1 is a table, and part2 is a standard column name
		auto binding = binder.GetMatchingBinding(col_ref.ColumnNames()[0], col_ref.ColumnNames()[1], error);
		if (binding) {
			// it is! return the column reference directly
			if (col_ref.IsMacroArgument()) {
				return col_ref.Copy();
			}
			return binder.bind_context.CreateColumnReference(binding->GetBindingAlias(), col_ref.GetColumnName());
		}
		auto parameter = QualifyFunctionParameter(col_ref);
		if (parameter) {
			return parameter;
		}

		// otherwise check if we can turn this into a struct extract
		ErrorData other_error;
		auto qualified_col_ref = QualifyColumnName(col_ref, col_ref.ColumnNames()[0], other_error);
		if (qualified_col_ref) {
			// we could: create a struct extract
			return CreateStructExtract(std::move(qualified_col_ref), col_ref.ColumnNames()[1]);
		}
		// we could not! Try creating an implicit struct_pack
		return CreateStructPack(col_ref);
	}

	// three or more dots
	return QualifyColumnNameWithManyDots(col_ref, error);
}

} // namespace duckdb
