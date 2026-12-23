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
                                 optional_ptr<HavingBinder> having_binder_p)
    : binder(binder_p), lambda_bindings(lambda_bindings_p), having_binder(having_binder_p) {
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

// Build the candidate table-qualification interpretations for a reference "[qualifiers...].table", in precedence
// order (most top-level first): "catalog + schema path" before "schema path only".
static std::vector<BindingAlias> GetTableQualifications(const std::vector<Identifier> &names, idx_t table_index) {
	std::vector<BindingAlias> result;
	auto &table = names[table_index];
	if (table_index >= 1) {
		// interpret names[0] as the catalog and names[1..table_index-1] as the schema path
		std::vector<Identifier> schema_path;
		for (idx_t i = 1; i < table_index; i++) {
			schema_path.push_back(names[i]);
		}
		result.emplace_back(names[0], std::move(schema_path), table);
	}
	// interpret all qualifiers as a (nested) schema path with no catalog
	std::vector<Identifier> schema_path;
	for (idx_t i = 0; i < table_index; i++) {
		schema_path.push_back(names[i]);
	}
	result.emplace_back(Identifier(), std::move(schema_path), table);
	return result;
}

std::unique_ptr<ParsedExpression> ColumnQualifier::CreateStructPack(ColumnRefExpression &col_ref) {
	D_ASSERT(!col_ref.ColumnNames().empty());

	// the whole reference names a table - try to interpret it as "[catalog.][schema path.]table"
	ErrorData error;
	optional_ptr<Binding> binding;
	auto &names = col_ref.ColumnNames();
	for (auto &alias : GetTableQualifications(names, names.size() - 1)) {
		binding = binder.bind_context.GetBinding(alias, name_case, error);
		if (binding) {
			break;
		}
	}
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
	return std::make_unique<FunctionExpression>("struct_pack", std::move(child_expressions));
}

std::unique_ptr<ParsedExpression> ColumnQualifier::QualifyColumnName(const ParsedExpression &expr,
                                                                const Identifier &column_name, ErrorData &error) {
	auto using_binding = binder.bind_context.GetUsingBinding(column_name, name_case);
	if (using_binding) {
		// we are referencing a USING column
		// check if we can refer to one of the base columns directly
		if (using_binding->primary_binding.IsSet()) {
			// we can! just assign the table name and re-bind
			return binder.bind_context.CreateColumnReference(using_binding->primary_binding, column_name);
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
		auto lambda_ref = LambdaRefExpression::FindMatchingBinding(lambda_bindings, column_name, name_case);
		if (lambda_ref) {
			return lambda_ref;
		}
	}

	auto table_binding = binder.bind_context.GetMatchingBinding(column_name, name_case, expr);
	if (table_binding) {
		return binder.bind_context.CreateColumnReference(table_binding->GetBindingAlias(), column_name);
	}
	if (!macro_parameter && binder.macro_binding && binder.macro_binding->HasMatchingBinding(column_name, name_case) &&
	    (name_case == NameCase::Any || !HasColumnInAnyCase(column_name))) {
		return binder.bind_context.CreateColumnReference(binder.macro_binding->GetBindingAlias(), column_name);
	}

	// it's not, find candidates and error
	if (report_errors && name_case == NameCase::Any) {
		auto similar_bindings = binder.bind_context.GetSimilarBindings(column_name);
		error = ErrorData(BinderException::ColumnNotFound(column_name, similar_bindings));
	}
	return nullptr;
}

void ColumnQualifier::QualifyColumnNames(std::unique_ptr<ParsedExpression> &expr, std::vector<identifier_set_t> &lambda_params,
                                         const bool within_function_expression) {
	bool next_within_function_expression = false;
	switch (expr->GetExpressionType()) {
	case ExpressionType::COLUMN_REF: {
		auto &col_ref = expr->Cast<ColumnRefExpression>();

		std::unique_ptr<ParsedExpression> new_expr;
		for (const auto pass : NamePasses(rule)) {
			// don't qualify lambda parameters
			if (LambdaExpression::IsLambdaParameter(lambda_params, col_ref.GetName(), pass)) {
				return;
			}
			ErrorData error;
			new_expr = QualifyColumnName(col_ref, pass, error);
			if (new_expr || (pass == NameCase::Exact && NamesEnclosingTable(col_ref))) {
				break;
			}
		}

		if (new_expr) {
			if (!expr->GetAlias().empty()) {
				// Pre-existing aliases are added to the qualified column reference
				new_expr->SetAlias(expr->GetAlias());
			} else if (within_function_expression) {
				// Qualifying the column reference may add an alias, but this needs to be removed within function
				// expressions, because the alias here means a named parameter instead of a positional parameter
				new_expr->ClearAlias();
			}

			// replace the expression with the qualified column reference
			new_expr->SetQueryLocation(col_ref.GetQueryLocation());
			new_expr->SetNamedParameter(expr->IsNamedParameter());
			expr = std::move(new_expr);
		}
		return;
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
		// Special-handling for lambdas, which are inside function expressions.
		auto &function = expr->Cast<FunctionExpression>();
		if (!ExpressionBinder::IsUnnestFunction(function.FunctionName())) {
			QualifyFunction(function);
		}
		if (function.IsLambdaFunction()) {
			return QualifyColumnNamesInLambda(function, lambda_params);
		}

		next_within_function_expression = true;
		break;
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
	std::unique_ptr<ParsedExpression> new_colref;
	for (const auto pass : NamePasses(NameCase::Any)) {
		new_colref = QualifyColumnName(*colref, pass, error);
		if (new_colref) {
			break;
		}
	}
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

void ColumnQualifier::QualifyColumnNamesInLambda(FunctionExpression &function,
                                                 std::vector<identifier_set_t> &lambda_params) {
	for (auto &child : function.GetArgumentsMutable()) {
		if (child.GetExpression().GetExpressionClass() != ExpressionClass::LAMBDA) {
			// not a lambda expression
			QualifyColumnNames(child.GetExpressionMutable(), lambda_params, true);
			continue;
		}

		// special-handling for LHS lambda parameters
		// we do not qualify them, and we add them to the lambda_params vector
		auto &lambda_expr = child.GetExpressionMutable()->Cast<LambdaExpression>();
		std::string error_message;
		auto column_ref_expressions = lambda_expr.ExtractColumnRefExpressions(error_message);

		if (!error_message.empty()) {
			// possibly a JSON function, qualify both LHS and RHS
			QualifyColumnNames(lambda_expr.LeftMutable(), lambda_params, true);
			QualifyColumnNames(lambda_expr.RightMutable(), lambda_params, true);
			continue;
		}

		// push this level
		lambda_params.emplace_back();

		// push the lambda parameter names
		for (const auto &column_ref_expr : column_ref_expressions) {
			const auto &column_ref = column_ref_expr.get().Cast<ColumnRefExpression>();
			lambda_params.back().emplace(column_ref.GetName());
		}

		// only qualify in RHS
		QualifyColumnNames(lambda_expr.RightMutable(), lambda_params, true);

		// pop this level
		lambda_params.pop_back();
	}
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
	ErrorData best_error;
	idx_t best_error_priority = 0;
	// try each possible table position, from the most-qualified (table furthest to the right) to the least
	for (idx_t table_index = names.size() - 2;; table_index--) {
		auto &column_name = names[table_index + 1];
		for (auto &alias : GetTableQualifications(names, table_index)) {
			ErrorData attempt_error;
			auto binding = binder.GetMatchingBinding(alias, column_name, name_case, attempt_error);
			if (binding) {
				struct_extract_start = table_index + 2;
				return binder.bind_context.CreateColumnReference(binding->GetBindingAlias(), column_name);
			}
			if (name_case == NameCase::Exact &&
			    binder.GetMatchingBinding(alias, column_name, NameCase::Any, attempt_error)) {
				return nullptr;
			}
			idx_t priority = 0;
			if (TableBindingExists(alias)) {
				// the full qualification matched a binding, but it has no such column
				priority = 2;
			} else if (TableNameExists(alias.GetAlias())) {
				// the table name matches a binding, but the catalog/schema qualification does not
				priority = 1;
			}
			// prefer the first (most-qualified) error of the highest priority we have seen
			if (priority > best_error_priority || (priority == best_error_priority && !best_error.HasError())) {
				best_error = std::move(attempt_error);
				best_error_priority = priority;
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
	error = std::move(best_error);
	return nullptr;
}

bool ColumnQualifier::TableNameExists(const Identifier &table_name) {
	return absl::c_any_of(binder.bind_context.GetBindingsList(), [&](const std::unique_ptr<Binding> &binding) {
		return SameInAnyCase(binding->GetBindingAlias().GetAlias(), table_name);
	});
}

bool ColumnQualifier::TableBindingExists(const BindingAlias &alias) {
	return absl::c_any_of(binder.bind_context.GetBindingsList(), [&](const std::unique_ptr<Binding> &binding) {
		return binding->GetBindingAlias().Matches(alias, NameCase::Any);
	});
}

bool ColumnQualifier::HasColumnInAnyCase(const Identifier &column_name) {
	return !binder.bind_context.GetMatchingBindings(column_name, NameCase::Any).empty();
}

bool ColumnQualifier::YieldsToEnclosingTable(const ColumnRefExpression &col_ref) {
	return col_ref.IsQualified() ||
	       (TableNameExists(col_ref.GetColumnName()) && !HasColumnInAnyCase(col_ref.GetColumnName()));
}

bool ColumnQualifier::NamesEnclosingTable(ColumnRefExpression &col_ref) {
	return YieldsToEnclosingTable(col_ref) && binder.HasEnclosingScope() &&
	       binder.GetInnermostScope().ResolveColumn(col_ref, 0, NameCase::Exact, false).found;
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
	if (col_ref.MacroParameter().IsValid() || !binder.macro_binding ||
	    !SameName(names[0], binder.macro_binding->dummy_name, name_case) ||
	    !binder.macro_binding->HasMatchingBinding(names[1], name_case)) {
		return nullptr;
	}
	return binder.bind_context.CreateColumnReference(binder.macro_binding->GetBindingAlias(), names[1]);
}

std::unique_ptr<ParsedExpression> ColumnQualifier::QualifyColumnName(ColumnRefExpression &colref, NameCase pass,
                                                                ErrorData &error) {
	name_case = pass;
	auto qualified_colref = QualifyColumnNameInternal(colref, error);
	if (!qualified_colref || !having_binder || colref.MacroParameter().IsValid()) {
		return qualified_colref;
	}
	auto group_index = having_binder->TryBindGroup(*qualified_colref);
	if (group_index.IsValid() || !having_binder->ClaimsAlias(colref, pass)) {
		return qualified_colref;
	}
	return nullptr;
}

std::unique_ptr<ParsedExpression> ColumnQualifier::QualifyColumnNameInternal(ColumnRefExpression &col_ref,
                                                                        ErrorData &error) {
	if (!col_ref.IsQualified() && !col_ref.MacroParameter().IsValid()) {
		if (col_ref.IsMacroArgument()) {
			return col_ref.Copy();
		}
		// Try binding as a lambda parameter.
		auto lambda_ref = LambdaRefExpression::FindMatchingBinding(lambda_bindings, col_ref.GetColumnName(), name_case);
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
		if (qualified_col_ref || (name_case == NameCase::Exact && HasColumnInAnyCase(col_ref.GetColumnName()))) {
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
		const BindingAlias table(col_ref.ColumnNames()[0]);
		auto binding = binder.GetMatchingBinding(table, col_ref.GetColumnName(), name_case, error);
		if (binding) {
			// it is! return the column reference directly
			if (col_ref.IsMacroArgument()) {
				return col_ref.Copy();
			}
			return binder.bind_context.CreateColumnReference(binding->GetBindingAlias(), col_ref.GetColumnName());
		}
		if (name_case == NameCase::Exact &&
		    binder.GetMatchingBinding(table, col_ref.GetColumnName(), NameCase::Any, error)) {
			return nullptr;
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
