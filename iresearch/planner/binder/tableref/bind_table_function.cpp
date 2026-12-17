#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/macro_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_macro_catalog_entry.hpp"
#include "iresearch/common/stack_depth.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/comparison_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/expression/subquery_expression.hpp"
#include "iresearch/parser/expression/window_expression.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/tableref/emptytableref.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"
#include "iresearch/function/macro_function.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/expression_binder/table_function_binder.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_secure_view.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/function/window/rows_functions.hpp"
#include "iresearch/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"

#include "iresearch/planner/expression/bound_window_expression.hpp"
#include "iresearch/planner/operator/logical_window.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

enum class TableFunctionBindType { STANDARD_TABLE_FUNCTION, TABLE_IN_OUT_FUNCTION, TABLE_PARAMETER_FUNCTION };

static TableFunctionBindType GetTableFunctionBindType(TableFunctionCatalogEntry &table_function,
                                                      std::vector<std::unique_ptr<ParsedExpression>> &expressions) {
	// first check if all expressions are scalar
	// if they are we always bind as a standard table function
	bool all_scalar = true;
	for (auto &expr : expressions) {
		if (!expr->IsScalar()) {
			all_scalar = false;
			break;
		}
	}
	if (all_scalar) {
		return TableFunctionBindType::STANDARD_TABLE_FUNCTION;
	}
	// if we have non-scalar parameters - we need to look at the function definition to decide how to bind
	// if a function does not have an in_out_function defined, we need to bind as a standard table function regardless
	bool has_in_out_function = false;
	bool has_standard_table_function = false;
	bool has_table_parameter = false;
	for (idx_t function_idx = 0; function_idx < table_function.functions.Size(); function_idx++) {
		const auto &function = *table_function.functions.GetFunctionByOffset(function_idx);
		for (auto &param : function.GetSignature().GetParameters()) {
			if (param.GetType().id() == LogicalTypeId::TABLE) {
				has_table_parameter = true;
			}
		}
		if (function.in_out_function) {
			has_in_out_function = true;
		} else if (function.function || function.bind_replace || function.bind_operator) {
			has_standard_table_function = true;
		} else {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Function ", SQLQuotedIdentifier::ToString(table_function.name),
			                        " has neither in_out_function nor function defined"));
		}
	}
	if (has_table_parameter) {
		if (table_function.functions.Size() != 1) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Function ", SQLQuotedIdentifier::ToString(table_function.name),
			                        " has a TABLE parameter, and multiple function overloads - this is not supported"));
		}
		return TableFunctionBindType::TABLE_PARAMETER_FUNCTION;
	}
	if (has_in_out_function && has_standard_table_function) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Function ", SQLQuotedIdentifier::ToString(table_function.name),
		                        " is both an in_out_function and a table function"));
	}
	return has_in_out_function ? TableFunctionBindType::TABLE_IN_OUT_FUNCTION
	                           : TableFunctionBindType::STANDARD_TABLE_FUNCTION;
}

void Binder::BindTableInTableOutFunction(std::vector<std::unique_ptr<ParsedExpression>> &expressions, BoundStatement &subquery) {
	auto binder = Binder::CreateBinder(this->context, this);
	// generate a subquery and bind that (i.e. UNNEST([1,2,3]) becomes UNNEST((SELECT [1,2,3]))
	auto select_node = std::make_unique<SelectNode>();
	select_node->select_list = std::move(expressions);
	select_node->from_table = std::make_unique<EmptyTableRef>();
	subquery = binder->BindNode(*select_node);
	MoveCorrelatedExpressions(*binder);
}

bool Binder::BindTableFunctionParameters(TableFunctionCatalogEntry &table_function,
                                         std::vector<std::unique_ptr<ParsedExpression>> &expressions,
                                         std::vector<std::unique_ptr<Expression>> &positional_arguments,
                                         std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &named_arguments,
                                         BoundStatement &subquery, bool &table_in_out, ErrorData &error) {
	auto bind_type = GetTableFunctionBindType(table_function, expressions);
	if (bind_type == TableFunctionBindType::TABLE_IN_OUT_FUNCTION) {
		// bind table in-out function - its arguments are the columns of the subquery, so there is nothing to fold
		BindTableInTableOutFunction(expressions, subquery);
		table_in_out = true;
		return true;
	}
	bool seen_subquery = false;
	for (auto &child : expressions) {
		Identifier parameter_name;

		// hack to make named parameters work
		if (child->GetExpressionType() == ExpressionType::COMPARE_EQUAL) {
			// comparison, check if the LHS is a columnref
			auto &comp = child->Cast<ComparisonExpression>();
			if (comp.Left().GetExpressionType() == ExpressionType::COLUMN_REF) {
				auto &colref = comp.Left().Cast<ColumnRefExpression>();
				if (!colref.IsQualified()) {
					parameter_name = colref.GetColumnName();
					child = std::move(comp.RightMutable());
				}
			}
		} else if (!child->GetAlias().empty()) {
			// <name> => <expression> will set the alias of <expression> to <name>
			parameter_name = child->GetAlias();
		}
		if (bind_type == TableFunctionBindType::TABLE_PARAMETER_FUNCTION &&
		    child->GetExpressionType() == ExpressionType::SUBQUERY) {
			D_ASSERT(table_function.functions.Size() == 1);
			const auto &fun = *table_function.functions.GetFunctionByOffset(0);
			if (table_function.functions.Size() != 1 || fun.GetSignature().GetPositionalParameterCount() == 0) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				                ERR_MSG("Only table-in-out functions can have subquery parameters - ",
				                        SQLQuotedIdentifier::ToString(fun.GetName()), " only accepts constant parameters"),
				                CURSOR_POS(child->GetQueryLocation()));
			}
			if (seen_subquery) {
				error = ERROR_DATA(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				                   ERR_MSG("Table function can have at most one subquery parameter"),
				                   CURSOR_POS(child->GetQueryLocation()));
				return false;
			}
			auto binder = Binder::CreateBinder(this->context, this);
			auto &se = child->Cast<SubqueryExpression>();
			subquery = binder->BindNode(*se.Subquery()->node);
			MoveCorrelatedExpressions(*binder);
			seen_subquery = true;
			positional_arguments.push_back(std::make_unique<BoundConstantExpression>(Value(LogicalType::TABLE)));
			continue;
		}

		TableFunctionBinder binder(*this, context, table_function.name.GetIdentifierName());
		auto expr = binder.Bind(child);
		if (expr->HasParameter()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDETERMINATE_DATATYPE), ERR_MSG("Parameter types could not be resolved"));
		}
		if (!expr->IsScalar()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
			                ERR_MSG("Table function \"", table_function.name.GetIdentifierName(),
			                        "\" does not support lateral join column parameters - cannot use column \"",
			                        expr->GetName().GetIdentifierName(),
			                        "\" in this context.\nThe function only supports literals as parameters."),
			                CURSOR_POS(expr->GetQueryLocation()));
		}
		// The argument is folded to a constant only after the overload has been chosen, so that the bound
		// expression's STRING_LITERAL / INTEGER_LITERAL type reaches overload selection - which is what lets
		// "header = 1" match a BOOLEAN option, exactly as it already does for scalar functions
		if (parameter_name.empty()) {
			// unnamed parameter
			if (!named_arguments.empty()) {
				error = ERROR_DATA(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                   ERR_MSG("Unnamed parameters cannot come after named parameters"),
				                   CURSOR_POS(expr->GetQueryLocation()));
				return false;
			}
			positional_arguments.push_back(std::move(expr));
		} else {
			named_arguments.emplace_back(parameter_name, std::move(expr));
		}
	}
	return true;
}

static std::string GetAlias(const TableFunctionRef &ref) {
	if (!ref.alias.empty()) {
		return ref.alias.GetIdentifierName();
	}
	if (ref.function && ref.function->GetExpressionType() == ExpressionType::FUNCTION) {
		auto &function_expr = ref.function->Cast<FunctionExpression>();
		return function_expr.FunctionName().GetIdentifierName();
	}
	return std::string();
}

//! Postgres names the single column of a set-returning function after the alias of the function
//! (e.g. "SELECT t FROM generate_series(1, 2) t" returns the values, not a struct)
//! returns the original column name, which is kept available as a column alias
static Identifier ApplyPostgresSetofAliasCompatibility(const BaseTableFunction &table_function,
                                                       const TableFunctionRef &ref, std::vector<Identifier> &return_names) {
	if (table_function.return_type != TableFunctionReturnType::SET_RETURNING_FUNCTION || ref.alias.empty() ||
	    !ref.column_name_alias.empty() || return_names.size() != 1) {
		return Identifier();
	}
	auto original_name = return_names[0];
	return_names[0] = ref.alias;
	return original_name;
}

static Identifier ApplyPostgresBaseResultAlias(const MacroFunction &definition, const TableFunctionRef &ref,
                                               std::vector<Identifier> &names) {
	if (definition.return_types.size() != 1 || ref.alias.empty() || !ref.column_name_alias.empty() || names.empty()) {
		return Identifier();
	}
	if (!definition.return_names.empty()) {
		return ref.alias;
	}
	auto original_name = names[0];
	names[0] = ref.alias;
	return original_name;
}

//! Keep the original column name of a set-returning function bindable, e.g. "SELECT t.generate_series FROM
//! generate_series(1, 2) t" - the original name is hidden from * since the column is emitted under the alias
static void AddPostgresSetofColumnAlias(BindContext &bind_context, TableIndex bind_index,
                                        const Identifier &original_name) {
	if (original_name.empty()) {
		return;
	}
	bind_context.AddColumnAlias(bind_index, original_name, 0);
}

static bool PlanSupportsStatementCache(const LogicalOperator &op) {
	StackDepth::Check();
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		if (get.bind_data && !get.bind_data->SupportStatementCache()) {
			return false;
		}
	}
	for (auto &child : op.children) {
		if (!PlanSupportsStatementCache(*child)) {
			return false;
		}
	}
	return true;
}

BoundStatement Binder::BindTableFunctionInternal(BoundTableFunction &table_function, const TableFunctionRef &ref,
                                                 std::vector<Value> parameters, named_argument_map_t named_parameters,
                                                 std::vector<LogicalType> input_table_types,
                                                 std::vector<Identifier> input_table_names,
                                                 optional_ptr<std::unique_ptr<LogicalOperator>> input_plan) {
	auto function_name = GetAlias(ref);
	auto &column_name_alias = ref.column_name_alias;
	auto bind_index = GenerateTableIndex();
	// perform the binding
	std::unique_ptr<FunctionData> bind_data;
	std::vector<LogicalType> return_types;
	std::vector<Identifier> return_names;
	auto constexpr ordinality_name = "ordinality";
	std::string ordinality_column_name = ordinality_name;
	optional_idx ordinality_column_id;
	// the function binder has placed them already, but not for a table in-out call or a direct bind
	table_function.GetSignature().FillNamedDefaults(context, named_parameters);
	table_function.SetCallArguments(parameters, named_parameters);
	const ClientContext::AccessScope access_scope {.role = &ActsAs(), .properties = &GetStatementProperties()};
	ClientContext::AccessScopeGuard access_guard(context, access_scope);
	if (table_function.bind || table_function.bind_replace || table_function.bind_operator) {
		TableFunctionBindInput bind_input(parameters, named_parameters, input_table_types, input_table_names,
		                                  table_function.function_info.get(), this, table_function, ref, input_plan);
		bind_input.table_index = bind_index;
		if (table_function.bind_operator) {
			auto new_plan = table_function.bind_operator(context, bind_input, bind_index, return_names);
			if (new_plan) {
				if (!PlanSupportsStatementCache(*new_plan)) {
					SetAlwaysRequireRebind();
				}
				new_plan->ResolveOperatorTypes();
				if (new_plan->types.size() != return_names.size()) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
					                ERR_MSG("Failed to bind ", SQLQuotedIdentifier::ToString(table_function.GetName()),
					                        ": return_types/names must have same size"));
				}
				for (auto &binding : new_plan->GetColumnBindings()) {
					if (binding.table_index != bind_index) {
						THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
						                ERR_MSG("Failed to bind ", SQLQuotedIdentifier::ToString(table_function.GetName()),
						                        ": root bind index must be the passed in bind index"));
					}
				}
				auto setof_column_name = ApplyPostgresSetofAliasCompatibility(table_function, ref, return_names);
				BoundStatement result;
				bind_context.AddGenericBinding(bind_index, Identifier(function_name), return_names, new_plan->types);
				AddPostgresSetofColumnAlias(bind_context, bind_index, setof_column_name);
				result.names = return_names;
				result.types = new_plan->types;
				result.plan = std::move(new_plan);
				return result;
			}
		}
		if (table_function.bind_replace) {
			auto new_plan = table_function.bind_replace(context, bind_input);
			if (new_plan) {
				if (!ref.alias.empty()) {
					new_plan->alias = ref.alias;
				}
				if (!ref.column_name_alias.empty()) {
					new_plan->column_name_alias = ref.column_name_alias;
				}
				return Bind(*new_plan);
			}
		}
		if (!table_function.bind) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Failed to bind ", SQLQuotedIdentifier::ToString(table_function.GetName()),
			                        ": nullptr returned from bind_replace without bind function"));
		}
		bind_data = table_function.bind(context, bind_input, return_types, return_names);
		if (ref.with_ordinality == OrdinalityType::WITH_ORDINALITY) {
			// check if column name 'ordinality' already exists and if so, replace it iteratively until free name is
			// found
			identifier_set_t ci_return_names;
			idx_t ordinality_name_suffix = 0;
			for (auto &n : return_names) {
				ci_return_names.insert(n);
			}
			for (auto &n : column_name_alias) {
				ci_return_names.insert(n);
			}
			while (ci_return_names.find(ordinality_column_name) != ci_return_names.end()) {
				ordinality_column_name = absl::StrCat(ordinality_name, ordinality_name_suffix++);
			}
			if (!correlated_columns.empty()) {
				return_types.emplace_back(LogicalType::BIGINT);
				return_names.emplace_back(ordinality_column_name);
				D_ASSERT(return_names.size() == return_types.size());
				ordinality_column_id = return_types.size() - 1;
			}
		}
	} else {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Cannot call function ", SQLQuotedIdentifier::ToString(table_function.GetName()),
		                        " directly - it has no bind function"));
	}
	if (bind_data && !bind_data->SupportStatementCache()) {
		SetAlwaysRequireRebind();
	}
	if (return_types.size() != return_names.size()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Failed to bind ", SQLQuotedIdentifier::ToString(table_function.GetName()),
		                        ": return_types/names must have same size"));
	}
	if (return_types.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Failed to bind ", SQLQuotedIdentifier::ToString(table_function.GetName()),
		                        ": Table function must return at least one column"));
	}
	auto setof_column_name = ApplyPostgresSetofAliasCompatibility(table_function, ref, return_names);
	// overwrite the names with any supplied aliases
	for (idx_t i = 0; i < column_name_alias.size() && i < return_names.size(); i++) {
		return_names[i] = column_name_alias[i];
	}
	for (idx_t i = 0; i < return_names.size(); i++) {
		if (return_names[i].empty()) {
			return_names[i] = Identifier(absl::StrCat("C", i));
		}
	}
	virtual_column_map_t virtual_columns;
	if (table_function.get_virtual_columns) {
		virtual_columns = table_function.get_virtual_columns(context, bind_data.get());
	}
	std::vector<column_t> row_id_columns;
	if (table_function.get_row_id_columns) {
		row_id_columns = table_function.get_row_id_columns(context, bind_data.get());
	}

	auto get = std::make_unique<LogicalGet>(bind_index, table_function, std::move(bind_data), return_types, return_names,
	                                 virtual_columns);
	get->bind_info = ref.bind_info;
	get->bound_role = BoundRole();
	get->parameters = parameters;
	get->named_parameters = named_parameters;
	get->source_ordinality = ref.with_ordinality;
	get->input_table_types = input_table_types;
	get->input_table_names = input_table_names;
	if (ref.with_ordinality == OrdinalityType::WITH_ORDINALITY && !correlated_columns.empty()) {
		get->ordinality_idx = ordinality_column_id;
	}
	if (table_function.in_out_function) {
		for (idx_t i = 0; i < return_types.size(); i++) {
			get->AddColumnId(i);
		}
	}

	// now add the table function to the bind context so its columns can be bound
	auto table = get->GetTable();
	bind_context.AddTableFunction(bind_index, Identifier(function_name), return_names, return_types,
	                              get->GetMutableColumnIds(), table.get(), std::move(virtual_columns),
	                              std::move(row_id_columns));
	if (table) {
		GetStatementProperties().RegisterDBRead(table->ParentCatalog(), context);
	}
	AddPostgresSetofColumnAlias(bind_context, bind_index, setof_column_name);

	if (ref.with_ordinality == OrdinalityType::WITH_ORDINALITY && correlated_columns.empty()) {
		auto window_index = GenerateTableIndex();
		auto window = std::make_unique<duckdb::LogicalWindow>(window_index);
		auto row_number = GetBuiltinWindowFunction(context, RowNumberFun::Name, {})->Bind(context);
		row_number->WindowStartMutable() = WindowBoundary::UNBOUNDED_PRECEDING;
		row_number->WindowEndMutable() = WindowBoundary::CURRENT_ROW_ROWS;
		Identifier ordinality_alias(ordinality_column_name);
		if (return_names.size() < column_name_alias.size()) {
			row_number->SetAlias(column_name_alias[return_names.size()]);
			ordinality_alias = column_name_alias[return_names.size()];
		} else {
			row_number->SetAlias(Identifier(ordinality_column_name));
		}
		return_names.push_back(ordinality_alias);
		return_types.push_back(LogicalType::BIGINT);
		window->expressions.push_back(std::move(row_number));
		window->types.push_back(LogicalType::BIGINT);
		window->children.push_back(std::move(get));
		bind_context.AddGenericBinding(window_index, Identifier(function_name), {ordinality_alias},
		                               {LogicalType::BIGINT});

		BoundStatement result;
		result.names = std::move(return_names);
		result.types = std::move(return_types);
		result.plan = std::move(window);
		return result;
	}
	BoundStatement result;
	result.names = std::move(return_names);
	result.types = std::move(return_types);
	result.plan = std::move(get);
	return result;
}

static std::vector<LogicalType> ReturnTypesOf(const BoundStatement &query, const std::vector<LogicalType> &return_types) {
	auto targets = query.types;
	if (return_types.size() <= targets.size()) {
		for (idx_t i = 0; i < return_types.size(); i++) {
			if (MacroFunction::ResultNeedsCast(targets[i], return_types[i])) {
				targets[i] = return_types[i];
			}
		}
	}
	return targets;
}

static std::unique_ptr<QueryNode> WithOrdinality(std::unique_ptr<QueryNode> node) {
	auto subquery = std::make_unique<SelectStatement>();
	subquery->node = std::move(node);
	auto result = std::make_unique<SelectNode>();
	result->select_list.push_back(std::make_unique<StarExpression>());
	auto row_number = std::make_unique<WindowExpression>("", "", RowNumberFun::Name);
	row_number->SetAlias(Identifier("ordinality"));
	result->select_list.push_back(std::move(row_number));
	result->from_table = std::make_unique<SubqueryRef>(std::move(subquery));
	return std::move(result);
}

BoundStatement Binder::Bind(TableFunctionRef &ref) {
	QueryErrorContext error_context(ref.query_location);

	D_ASSERT(ref.function->GetExpressionType() == ExpressionType::FUNCTION);
	auto &fexpr = ref.function->Cast<FunctionExpression>();

	EntryLookupInfo table_function_lookup(CatalogType::TABLE_FUNCTION_ENTRY, QualifiedName(fexpr.FunctionName()),
	                                      error_context);
	auto bound_name = BindTableName(fexpr.GetQualifiedName());
	optional_ptr<CatalogEntry> func_catalog_ptr;
	if (fexpr.IsBuiltin()) {
		func_catalog_ptr = GetBuiltinEntry(table_function_lookup, OnEntryNotFound::THROW_EXCEPTION);
	} else {
		auto found = entry_retriever.Find(
		    AclMode::NoRights, EntryLookupInfo(table_function_lookup, bound_name, fexpr.PositionalArgumentCount()),
		    OnEntryNotFound::RETURN_NULL);
		func_catalog_ptr = found.entry;
		if (found.shadowed &&
		    ExpressionBinder(*this, context)
		        .PrefersShadowedRoutine(fexpr, table_function_lookup, *found.entry, *found.shadowed, 0)) {
			func_catalog_ptr = found.shadowed;
		}
	}

	// DuckDB's typed catalog lookup can return a MACRO_ENTRY even when asked
	// for TABLE_FUNCTION_ENTRY (internal fallback). If we found a MACRO_ENTRY
	// or SCALAR_FUNCTION_ENTRY here, or need to find a scalar macro, normalize
	// dispatch:
	// - SCALAR_FUNCTION_ENTRY: wrap as `(SELECT f())` scalar subquery.
	// - MACRO_ENTRY (scalar macro, possibly mixed with table overloads):
	//   dispatch via BindTableMacro which resolves the right overload and
	//   synthesizes a query node from either a SCALAR_MACRO or TABLE_MACRO
	//   (see bind_table_macro_node.cpp).
	const bool need_scalar_wrap = !func_catalog_ptr || (func_catalog_ptr->type != CatalogType::TABLE_FUNCTION_ENTRY &&
	                                                    func_catalog_ptr->type != CatalogType::TABLE_MACRO_ENTRY &&
	                                                    func_catalog_ptr->type != CatalogType::MACRO_ENTRY);
	if (need_scalar_wrap) {
		if (!func_catalog_ptr) {
			EntryLookupInfo scalar_function_lookup(CatalogType::SCALAR_FUNCTION_ENTRY, bound_name, error_context);
			func_catalog_ptr = GetCatalogEntry(AclMode::NoRights, scalar_function_lookup, OnEntryNotFound::RETURN_NULL);
			if (!func_catalog_ptr) {
				EntryLookupInfo scalar_macro_lookup(CatalogType::MACRO_ENTRY, bound_name, error_context);
				func_catalog_ptr =
				    GetCatalogEntry(AclMode::NoRights, scalar_macro_lookup, OnEntryNotFound::RETURN_NULL);
			}
		}
		if (func_catalog_ptr && func_catalog_ptr->type != CatalogType::MACRO_ENTRY) {
			auto select = std::make_unique<SelectNode>();
			auto column = ref.function->Copy();
			if (!ref.alias.empty() && ref.column_name_alias.empty()) {
				column->SetAlias(ref.alias);
			}
			select->select_list.push_back(std::move(column));
			select->from_table = std::make_unique<EmptyTableRef>();
			if (func_catalog_ptr->type == CatalogType::SCALAR_FUNCTION_ENTRY &&
			    absl::c_any_of(func_catalog_ptr->Cast<ScalarFunctionCatalogEntry>().functions.functions,
			                   [](const std::shared_ptr<const ScalarFunction> &function) {
				                   return function->GetSignature().IsRecordResult();
			                   })) {
				auto fields = std::make_unique<StarExpression>();
				fields->ExpressionMutable() = std::move(select->select_list[0]);
				select->select_list[0] = std::move(fields);
			}
			auto subquery = std::make_unique<SelectStatement>();
			subquery->node = std::move(select);
			SubqueryRef subquery_ref(std::move(subquery), ref.alias.empty() ? fexpr.FunctionName() : ref.alias);
			subquery_ref.column_name_alias = ref.column_name_alias;
			subquery_ref.query_location = ref.query_location;
			return Bind(subquery_ref);
		}
		if (!func_catalog_ptr) {
			func_catalog_ptr = GetCatalogEntry(AclMode::NoRights, EntryLookupInfo(table_function_lookup, bound_name),
			                                   OnEntryNotFound::THROW_EXCEPTION);
		}
	}
	auto &func_catalog = *func_catalog_ptr;
	if (func_catalog.type == CatalogType::MACRO_ENTRY || func_catalog.type == CatalogType::TABLE_MACRO_ENTRY) {
		auto &macro_func = func_catalog.Cast<MacroCatalogEntry>();
		optional_ptr<MacroFunction> definition;
		BodyScope scope;
		auto query_node = BindTableMacro(fexpr, macro_func, 0, definition, scope);
		D_ASSERT(query_node);
		if (ref.with_ordinality == OrdinalityType::WITH_ORDINALITY) {
			query_node = WithOrdinality(std::move(query_node));
		}

		auto binder_child = Binder::CreateBinder(context, this);
		binder_child->alias = ref.alias.empty() ? "unnamed_query" : ref.alias;
		binder_child->allow_procedure_call = scope.lifted && allow_procedure_call;
		binder_child->cte_barrier = scope.role || scope.search_path;
		if (scope.role) {
			binder_child->BindAsFunctionBody(*scope.role);
			binder_child->acting.security_definer |= definition->security_definer;
		}
		if (scope.search_path) {
			binder_child->UseFunctionSearchPath(definition->config, macro_func.ParentCatalog(), entry_retriever);
		}
		BoundStatement query;
		try {
			query = binder_child->BindNode(*query_node);
		} catch (std::exception &ex) {
			ErrorData error(ex);
			error.AddQueryLocation(ref);
			error.Throw();
		}
		if (scope.role && definition->security_definer) {
			query.plan = std::make_unique<LogicalSecureView>(macro_func.name.GetIdentifierName(), std::move(query.plan));
		}
		auto targets = ReturnTypesOf(query, definition->return_types);
		query.plan = CastLogicalOperatorToTypes(query.types, targets, std::move(query.plan));
		query.types = std::move(targets);
		auto base_column_name = ApplyPostgresBaseResultAlias(*definition, ref, query.names);
		auto bind_index = query.plan->GetRootIndex();
		// remember ref here is TableFunctionRef and NOT base class
		bind_context.AddSubquery(bind_index,
		                         ref.alias.empty() ? Identifier(absl::StrCat("unnamed_query", bind_index.index))
		                                           : ref.alias,
		                         ref, query);
		AddPostgresSetofColumnAlias(bind_context, bind_index, base_column_name);
		MoveCorrelatedExpressions(*binder_child);
		return query;
	}
	D_ASSERT(func_catalog.type == CatalogType::TABLE_FUNCTION_ENTRY);
	auto &function = func_catalog.Cast<TableFunctionCatalogEntry>();

	// bind the input parameters to the function - they are folded to constants after the overload is chosen
	std::vector<std::unique_ptr<Expression>> positional_arguments;
	std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> named_arguments;
	BoundStatement subquery;
	bool table_in_out = false;
	ErrorData error;

	std::vector<std::unique_ptr<ParsedExpression>> children;
	for (auto &child : fexpr.GetArgumentsMutable()) {
		children.push_back(std::move(child.GetExpressionMutable()));
	}

	if (!BindTableFunctionParameters(function, children, positional_arguments, named_arguments, subquery, table_in_out,
	                                 error)) {
		error.AddQueryLocation(ref);
		error.Throw();
	}

	// selection, named-argument checking, folding and casting all happen in the function binder
	FunctionBinder function_binder(*this);
	std::vector<Value> parameters;
	named_argument_map_t named_parameters;
	auto best_function_idx =
	    table_in_out ? function_binder.BindTableInOutFunction(function.name, function.functions, subquery.types, error)
	                 : function_binder.BindFunction(function.name, function.functions, positional_arguments,
	                                                named_arguments, parameters, named_parameters, error);
	if (!best_function_idx.IsValid()) {
		error.AddQueryLocation(ref);
		error.Throw();
	}
	Execute(function);
	// copied out of the set: BindTableFunctionInternal fills in the bound return types
	BoundTableFunction table_function(function.functions.GetFunctionByOffset(best_function_idx.GetIndex()));

	std::vector<LogicalType> input_table_types;
	std::vector<Identifier> input_table_names;

	if (subquery.plan) {
		input_table_types = subquery.types;
		input_table_names = subquery.names;
	} else if (table_function.in_out_function) {
		for (auto &param : parameters) {
			input_table_types.push_back(param.type());
			input_table_names.push_back(Identifier());
		}
	}
	if (parameters.empty() && subquery.plan) {
		// the arguments are the columns of a subquery, so the declared types apply to those instead - the function
		// binder casts the folded constants of every other call shape
		const auto &signature = table_function.GetSignature();
		auto args = signature.GetArgs();
		for (idx_t i = 0; i < input_table_types.size(); i++) {
			if (i >= signature.GetPositionalParameterCount() && !args) {
				break;
			}
			auto target_type =
			    i < signature.GetPositionalParameterCount() ? signature.GetParameter(i).GetType() : args->GetType();
			if (target_type != LogicalType::ANY && target_type != LogicalType::POINTER &&
			    target_type.id() != LogicalTypeId::LIST) {
				input_table_types[i] = target_type;
			}
		}
	}

	BoundStatement get;
	try {
		get = BindTableFunctionInternal(table_function, ref, std::move(parameters), std::move(named_parameters),
		                                std::move(input_table_types), std::move(input_table_names), &subquery.plan);
	} catch (std::exception &ex) {
		error = ErrorData(ex);
		// if the error does not already contain a query location, add one
		if (error.ExtraInfo().count("position") == 0) {
			error.AddQueryLocation(ref);
		}
		error.Throw();
	}

	if (subquery.plan) {
		auto child_node = std::move(subquery.plan);

		std::reference_wrapper<LogicalOperator> node = *get.plan;

		while (!node.get().children.empty()) {
			D_ASSERT(node.get().children.size() == 1);
			if (node.get().children.size() != 1) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
				                ERR_MSG("Binder::CreatePlan<BoundTableFunction>: linear path expected, but found node with ",
				                        node.get().children.size(), " children"));
			}
			node = *node.get().children[0];
		}

		D_ASSERT(node.get().type == LogicalOperatorType::LOGICAL_GET);
		node.get().children.push_back(std::move(child_node));
	}
	BoundStatement result_statement;
	result_statement.names = get.names;
	result_statement.types = get.types;
	result_statement.plan = std::move(get.plan);
	return result_statement;
}

} // namespace duckdb
