#include "iresearch/catalog/catalog.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/collate_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/comparison_expression.hpp"
#include "iresearch/parser/expression/conjunction_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/default_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/positional_reference_expression.hpp"
#include "iresearch/parser/statement/insert_statement.hpp"
#include "iresearch/parser/query_node/insert_query_node.hpp"
#include "iresearch/parser/statement/merge_into_statement.hpp"
#include "iresearch/parser/query_node/merge_query_node.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/tableref/expressionlistref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/column_qualifier.hpp"
#include "iresearch/planner/expression_binder/insert_binder.hpp"
#include "iresearch/planner/operator/logical_insert.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_dummy_scan.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/expression_binder/where_binder.hpp"
#include "iresearch/planner/expression_binder/update_binder.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/parser/statement/update_statement.hpp"
#include "iresearch/planner/expression/bound_default_expression.hpp"
#include "iresearch/catalog/catalog_entry/index_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/scalar/struct_functions.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/storage/table_storage_info.hpp"
#include "iresearch/parser/tableref/emptytableref.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/parser/tableref/bound_ref_wrapper.hpp"
#include "iresearch/parser/expression/lambda_expression.hpp"
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/parser/expression/type_expression.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <ranges>

namespace duckdb {

void Binder::CheckInsertColumnCountMismatch(idx_t expected_columns, idx_t result_columns, bool columns_provided,
                                            const Identifier &tname) {
	if (result_columns != expected_columns) {
		throw BinderException(absl::StrCat(
		    !columns_provided ? "table " : "Column name/value mismatch for insert on ",
		    SQLQuotedIdentifier::ToString(tname), !columns_provided ? " has " : ": expected ", expected_columns,
		    " columns but ", result_columns, " values were supplied"));
	}
}

void Binder::TryReplaceDefaultExpression(std::unique_ptr<ParsedExpression> &expr, const TableCatalogEntry &table,
                                         const ColumnDefinition &column) {
	if (expr->GetExpressionType() != ExpressionType::VALUE_DEFAULT) {
		return;
	}
	expr = Binder::QualifiedDefaultValue(context, table, column);
}

void Binder::OmitRemoteDefaults(const TableCatalogEntry &table, const std::vector<LogicalIndex> &named_column_map,
                                std::span<const std::vector<std::unique_ptr<ParsedExpression>>> rows,
                                physical_index_vector_t<idx_t> &column_index_map) {
	if (!table.catalog.Supports(RemoteCapability::APPLY_DEFAULTS)) {
		return;
	}
	for (idx_t i = 0; i < named_column_map.size(); i++) {
		const idx_t defaults = absl::c_count_if(
		    rows, [&](const auto &row) { return row[i]->GetExpressionType() == ExpressionType::VALUE_DEFAULT; });
		auto &column = table.GetColumn(named_column_map[i]);
		if (defaults == rows.size()) {
			for (idx_t position = column_index_map.size(); position < table.GetColumns().PhysicalColumnCount(); position++) {
				column_index_map.push_back(position);
			}
			column_index_map[column.Physical()] = DConstants::INVALID_INDEX;
		} else if (defaults != 0 && column.Category() == TableColumnType::REMOTE_DEFAULT) {
			throw BinderException("DEFAULT for column \"%s\" of the attached table \"%s\" must be in every row of the "
			                      "VALUES list or in none",
			                      column.Name().GetIdentifierName(), table.name.GetIdentifierName());
		}
	}
}

std::vector<PhysicalIndex> Binder::EraseOmitted(const physical_index_vector_t<idx_t> &column_index_map,
                                                std::vector<std::unique_ptr<Expression>> &values) {
	std::vector<PhysicalIndex> columns;
	columns.reserve(values.size());
	for (idx_t i = 0; i < values.size(); i++) {
		if (column_index_map.empty() || column_index_map[PhysicalIndex(i)] != DConstants::INVALID_INDEX) {
			columns.emplace_back(i);
		} else {
			values[i].reset();
		}
	}
	std::erase(values, nullptr);
	return columns;
}

void Binder::ExpandDefaultInValuesList(InsertQueryNode &node, TableCatalogEntry &table,
                                       optional_ptr<ExpressionListRef> values_list,
                                       const std::vector<LogicalIndex> &named_column_map,
                                       physical_index_vector_t<idx_t> &column_index_map) {
	if (!values_list) {
		return;
	}
	idx_t expected_columns = node.columns.empty() ? table.GetColumns().PhysicalColumnCount() : node.columns.size();

	// special case: check if we are inserting from a VALUES statement
	auto &expr_list = values_list->Cast<ExpressionListRef>();
	expr_list.expected_types.resize(expected_columns);
	expr_list.expected_names.resize(expected_columns);
	expr_list.case_sensitive_names = table.GetColumns().IsCaseSensitive();

	D_ASSERT(!expr_list.values.empty());
	CheckInsertColumnCountMismatch(expected_columns, expr_list.values[0].size(), !node.columns.empty(), table.name);
	OmitRemoteDefaults(table, named_column_map, expr_list.values, column_index_map);

	// VALUES list!
	for (idx_t col_idx = 0; col_idx < expected_columns; col_idx++) {
		D_ASSERT(named_column_map.size() >= col_idx);
		auto &table_col_idx = named_column_map[col_idx];

		// set the expected types as the types for the INSERT statement
		auto &column = table.GetColumn(table_col_idx);
		expr_list.expected_types[col_idx] = table.GetExpectedTypeForInsert(column);
		expr_list.expected_names[col_idx] = column.Name();

		// A generated column only accepts DEFAULT (its value is computed, not stored); anything else is an error,
		// matching PostgreSQL. Otherwise, replace any DEFAULT with the column's default expression.
		std::unique_ptr<ParsedExpression> default_value;
		for (idx_t list_idx = 0; list_idx < expr_list.values.size(); list_idx++) {
			auto &value = expr_list.values[list_idx][col_idx];
			if (value->GetExpressionType() != ExpressionType::VALUE_DEFAULT) {
				if (column.Generated()) {
					throw BinderException("Cannot insert a non-DEFAULT value into generated column \"%s\"",
					                      column.Name().GetIdentifierName());
				}
				continue;
			}
			if (!default_value) {
				default_value = QualifiedDefaultValue(context, table, column);
			}
			value = default_value->Copy();
		}
	}
}

void Binder::ComputeStoredGeneratedColumns(TableCatalogEntry &table, std::vector<std::unique_ptr<Expression>> &column_values) {
	auto &columns = table.GetColumns();
	if (!absl::c_any_of(columns.Logical(), [](const ColumnDefinition &col) {
		    return col.Category() == TableColumnType::GENERATED_STORED;
	    })) {
		return;
	}
	// column_values holds each physical column's value expression (source ref / DEFAULT), with the generated
	// slots empty. Bind each stored generated expression against a synthetic binding of the physical columns,
	// then replace every reference with that column's value expression, so the result references only the source
	// and generated columns stay in the same projection.
	std::vector<Identifier> names;
	std::vector<LogicalType> types;
	names.reserve(columns.PhysicalColumnCount());
	types.reserve(columns.PhysicalColumnCount());
	for (auto &col : columns.Physical()) {
		names.push_back(col.Name());
		types.push_back(col.Type());
	}
	auto column_index = GenerateTableIndex();
	auto generated_binder = Binder::CreateBinder(context, this);
	generated_binder->BindStoredDefinition();
	generated_binder->bind_context.AddGenericBinding(column_index, table.name, names, types, columns.IsCaseSensitive());
	ExpressionBinder generated_expr_binder(*generated_binder, context);
	idx_t pos = 0;
	for (auto &col : columns.Physical()) {
		if (col.Category() == TableColumnType::GENERATED_STORED) {
			auto generated_expr = Binder::QualifiedGeneratedExpression(context, table, col);
			ExpandStoredGeneratedExpression(generated_expr, table);
			auto bound = generated_expr_binder.Bind(generated_expr);
			ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
			    bound, [&](BoundColumnRefExpression &colref, std::unique_ptr<Expression> &child) {
				    if (colref.Binding().table_index == column_index) {
					    child = column_values[colref.Binding().column_index]->Copy();
				    }
			    });
			column_values[pos] = BoundCastExpression::AddCastToType(*this, std::move(bound), col.Type());
		}
		pos++;
	}
}

std::unique_ptr<LogicalOperator> Binder::ResolveInputProjection(LogicalInsert &insert,
                                                           const IndexVector<idx_t, PhysicalIndex> &column_index_map,
                                                           std::unique_ptr<LogicalOperator> root,
                                                           const std::vector<LogicalType> &source_types) {
	auto &table = insert.table;
	auto source_bindings = root->GetColumnBindings();

	// Compute one non-generated physical column: the user value (reordered from the source) or, when unmapped,
	// its DEFAULT expression. Both are logical-safe (column refs / constants).
	auto bind_base_column = [&](const ColumnDefinition &col) -> std::unique_ptr<Expression> {
		auto storage_idx = col.StorageOid();
		auto mapped_index = column_index_map.empty() ? storage_idx : column_index_map[col.Physical()];
		if (mapped_index == DConstants::INVALID_INDEX) {
			return std::move(insert.bound_defaults[storage_idx]);
		}
		auto &original_type = source_types[mapped_index];
		auto source_binding = source_bindings[mapped_index];
		auto expression = table.GetDefaultExpressionForColumn(context, original_type, col.Type(), source_binding,
		                                                      *insert.bound_defaults[storage_idx]);
		if (!expression->HasQueryLocation() && root->type == LogicalOperatorType::LOGICAL_PROJECTION) {
			expression->SetQueryLocation(root->expressions[mapped_index]->GetQueryLocation());
		}
		return expression;
	};

	// Fill each non-generated physical column's value; stored generated columns are computed from those, so
	// everything stays in one projection over the source.
	std::vector<std::unique_ptr<Expression>> select_list(table.GetColumns().PhysicalColumnCount());
	idx_t idx = 0;
	for (auto &col : table.GetColumns().Physical()) {
		if (col.Category() != TableColumnType::GENERATED_STORED) {
			select_list[idx] = bind_base_column(col);
		}
		idx++;
	}
	ComputeStoredGeneratedColumns(table, select_list);

	bool can_inline_projection = root->type == LogicalOperatorType::LOGICAL_PROJECTION;
	if (can_inline_projection) {
		for (auto &expression : root->expressions) {
			if (expression->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
				can_inline_projection = false;
				break;
			}
		}
	}
	if (can_inline_projection) {
		auto &child_projection = root->Cast<LogicalProjection>();
		for (auto &expression : select_list) {
			ExpressionIterator::EnumerateExpression(expression, [&](std::unique_ptr<Expression> &child) {
				if (child->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
					return;
				}
				auto &column_ref = child->Cast<BoundColumnRefExpression>();
				if (column_ref.Binding().table_index != child_projection.table_index) {
					return;
				}
				child = child_projection.expressions[column_ref.Binding().column_index]->Copy();
			});
		}
		root = std::move(child_projection.children[0]);
	}

	auto projection = std::make_unique<LogicalProjection>(GenerateTableIndex(), std::move(select_list));
	projection->AddChild(std::move(root));
	return std::move(projection);
}

void DoUpdateSetQualify(std::unique_ptr<ParsedExpression> &expr, const std::string &table_name,
                        std::vector<identifier_set_t> &lambda_params);

void DoUpdateSetQualifyInLambda(FunctionExpression &function, const std::string &table_name,
                                std::vector<identifier_set_t> &lambda_params) {
	for (auto &child : function.GetArgumentsMutable()) {
		if (child.GetExpression().GetExpressionClass() != ExpressionClass::LAMBDA) {
			DoUpdateSetQualify(child.GetExpressionMutable(), table_name, lambda_params);
			continue;
		}

		// Special-handling for LHS lambda parameters.
		// We do not qualify them, and we add them to the lambda_params vector.
		auto &lambda_expr = child.GetExpressionMutable()->Cast<LambdaExpression>();

		// Push the lambda parameter names of this level.
		lambda_params.push_back(lambda_expr.ParameterNames());

		// Only qualify in the RHS of the expression.
		ParsedExpressionIterator::EnumerateChildren(
		    *lambda_expr.RightMutable(),
		    [&](std::unique_ptr<ParsedExpression> &child) { DoUpdateSetQualify(child, table_name, lambda_params); });

		lambda_params.pop_back();
	}
}

void DoUpdateSetQualify(std::unique_ptr<ParsedExpression> &expr, const std::string &table_name,
                        std::vector<identifier_set_t> &lambda_params) {
	// We avoid ambiguity with EXCLUDED columns by qualifying all column references.
	switch (expr->GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF: {
		auto &col_ref = expr->Cast<ColumnRefExpression>();
		if (col_ref.IsQualified()) {
			return;
		}

		// Don't qualify lambda parameters.
		if (LambdaExpression::IsLambdaParameter(lambda_params, col_ref.GetName())) {
			return;
		}

		// Qualify the column reference.
		expr = std::make_unique<ColumnRefExpression>(col_ref.GetColumnName(), Identifier(table_name));
		return;
	}
	case ExpressionClass::FUNCTION: {
		// Special-handling for lambdas, which are inside function expressions.
		auto &function = expr->Cast<FunctionExpression>();
		if (function.IsLambdaFunction()) {
			return DoUpdateSetQualifyInLambda(function, table_name, lambda_params);
		}
		break;
	}
	case ExpressionClass::SUBQUERY: {
		throw BinderException("DO UPDATE SET clause cannot contain a subquery");
	}
	default:
		break;
	}

	ParsedExpressionIterator::EnumerateChildren(
	    *expr, [&](std::unique_ptr<ParsedExpression> &child) { DoUpdateSetQualify(child, table_name, lambda_params); });
}

std::unique_ptr<UpdateSetInfo> CreateSetInfoForReplace(TableCatalogEntry &table, InsertQueryNode &insert,
                                                  const TableStorageInfo &storage_info) {
	auto set_info = std::make_unique<UpdateSetInfo>();

	auto &columns = set_info->columns;
	// REPLACE is rewritten to UPDATE. Conflict-key columns are used to match existing rows and
	// should not be part of the SET list.
	irs::containers::NodeHashSet<column_t> conflict_columns;
	for (auto &index : storage_info.index_info) {
		if (!index.is_unique) {
			continue;
		}
		for (auto &column_id : index.column_set) {
			conflict_columns.insert(column_id);
		}
	}

	auto &column_list = table.GetColumns();
	if (insert.columns.empty()) {
		for (auto &column : column_list.Physical()) {
			// FIXME: can these column names be aliased somehow?
			if (conflict_columns.count(column.Physical().index)) {
				continue;
			}
			columns.emplace_back(column.Name());
		}
	} else {
		// a list of columns was explicitly supplied, only update those
		for (auto &name : insert.columns) {
			auto &column = column_list.GetColumn(name);
			if (conflict_columns.count(column.Physical().index)) {
				continue;
			}
			columns.push_back(name);
		}
	}

	// Create 'excluded' qualified column references of these columns
	for (auto &column : columns) {
		set_info->expressions.push_back(std::make_unique<ColumnRefExpression>(column, "excluded"));
	}

	return set_info;
}

void Binder::BindInsertColumnList(TableCatalogEntry &table, std::vector<Identifier> &columns, bool default_values,
                                  std::vector<LogicalIndex> &named_column_map, std::vector<LogicalType> &expected_types,
                                  IndexVector<idx_t, PhysicalIndex> &column_index_map) {
	if (!columns.empty() || default_values) {
		// insertion statement specifies column list

		// create a mapping of (list index) -> (column index)
		const auto case_sensitive = table.GetColumns().IsCaseSensitive();
		identifier_map_t<idx_t> column_name_map(0, IdentifierHashFunction(case_sensitive),
		                                        IdentifierEquality(case_sensitive));
		for (idx_t i = 0; i < columns.size(); i++) {
			auto entry = column_name_map.insert(std::make_pair(columns[i], i));
			if (!entry.second) {
				throw BinderException("Duplicate column name %s in INSERT", columns[i]);
			}
			auto column_index = table.GetColumnIndex(columns[i]);
			if (column_index.index == COLUMN_IDENTIFIER_ROW_ID) {
				throw BinderException("Cannot explicitly insert values into rowid column");
			}
			auto &col = table.GetColumn(column_index);
			// A generated column may be named (PostgreSQL allows it, but only with
			// DEFAULT). The VALUES binder enforces DEFAULT-only, and an INSERT ...
			// SELECT that names a generated column is rejected by the caller. The
			// value is then computed by the defaults/generated projection.
			expected_types.push_back(col.Type());
			named_column_map.push_back(column_index);
		}
		for (auto &col : table.GetColumns().Physical()) {
			auto entry = column_name_map.find(col.Name());
			if (entry == column_name_map.end()) {
				// column not specified, set index to DConstants::INVALID_INDEX
				column_index_map.push_back(DConstants::INVALID_INDEX);
			} else {
				// column was specified, set to the index
				column_index_map.push_back(entry->second);
			}
		}
	} else {
		// insert by position and no columns specified - insertion into all columns of the table
		// intentionally don't populate 'column_index_map' as an indication of this
		for (auto &col : table.GetColumns().Physical()) {
			named_column_map.push_back(col.Logical());
			expected_types.push_back(col.Type());
		}
	}
}

static identifier_set_t GetConflictColumnNames(const TableStorageInfo &storage_info, TableCatalogEntry &table) {
	irs::containers::NodeHashSet<column_t> conflict_column_ids;
	for (auto &index : storage_info.index_info) {
		if (!index.is_unique) {
			continue;
		}
		for (auto &col_id : index.column_set) {
			conflict_column_ids.insert(col_id);
		}
	}
	identifier_set_t conflict_column_names;
	for (auto &col : table.GetColumns().Physical()) {
		if (conflict_column_ids.count(col.Physical().index)) {
			conflict_column_names.insert(col.Name());
		}
	}
	return conflict_column_names;
}

static std::vector<irs::containers::NodeHashSet<column_t>> ConflictArbiters(OnConflictInfo &on_conflict_info, TableCatalogEntry &table,
                                                        const TableStorageInfo &storage_info) {
	std::vector<irs::containers::NodeHashSet<column_t>> arbiters;
	if (on_conflict_info.indexed_columns.empty()) {
		for (auto &index : storage_info.index_info) {
			if (!index.is_unique) {
				continue;
			}
			if (index.check_mode == ConstraintCheckMode::DEFERRED) {
				// Without a conflict target, every constraint is a conflict target.
				throw BinderException("DEFERRED PRIMARY KEY or UNIQUE constraints cannot be ON CONFLICT targets, "
				                      "specify the ON CONFLICT columns of a constraint that is not DEFERRED");
			}
			if (!index.column_set.empty()) {
				arbiters.push_back(index.column_set);
			}
		}
		return arbiters;
	}
	auto &columns = table.GetColumns();
	identifier_map_t<idx_t> specified_columns;
	for (idx_t i = 0; i < on_conflict_info.indexed_columns.size(); i++) {
		specified_columns[on_conflict_info.indexed_columns[i]] = i;
		auto column_index = table.GetColumnIndex(on_conflict_info.indexed_columns[i]);
		if (column_index.index == COLUMN_IDENTIFIER_ROW_ID) {
			throw BinderException("Cannot specify ROWID as ON CONFLICT target");
		}
		auto &col = columns.GetColumn(column_index);
		if (col.Generated()) {
			throw BinderException("Cannot specify a generated column as ON CONFLICT target");
		}
	}
	irs::containers::NodeHashSet<column_t> on_conflict_filter;
	for (auto &col : columns.Physical()) {
		auto entry = specified_columns.find(col.Name());
		if (entry != specified_columns.end()) {
			on_conflict_filter.insert(col.Physical().index);
		}
	}
	bool deferred_index_matches = false;
	for (auto &index : storage_info.index_info) {
		if (!index.is_unique || on_conflict_filter != index.column_set) {
			continue;
		}
		if (index.check_mode == ConstraintCheckMode::DEFERRED) {
			deferred_index_matches = true;
			continue;
		}
		if (on_conflict_info.condition) {
			throw BinderException("ON CONFLICT WHERE clause is only supported in DO UPDATE SET ... WHERE ...\nThe "
			                      "WHERE clause after the conflict columns is used for partial indexes which are not "
			                      "supported.");
		}
		arbiters.push_back(std::move(on_conflict_filter));
		return arbiters;
	}
	if (deferred_index_matches) {
		throw BinderException("DEFERRED PRIMARY KEY or UNIQUE constraints cannot be ON CONFLICT targets");
	}
	throw BinderException("The specified columns as conflict target are not referenced by a UNIQUE/PRIMARY KEY "
	                      "CONSTRAINT or INDEX");
}

struct ReplacedColumns {
	std::vector<PhysicalIndex> columns;
	bool whole_row = true;
	bool generated = false;
};

static ReplacedColumns GetReplacedColumns(TableCatalogEntry &table, const std::vector<Identifier> &listed,
                                          const irs::containers::NodeHashSet<column_t> &key) {
	irs::containers::NodeHashSet<column_t> named;
	for (auto &name : listed) {
		auto &column = table.GetColumn(name);
		if (!column.Generated()) {
			named.insert(column.Physical().index);
		}
	}
	ReplacedColumns result;
	for (auto &column : table.GetColumns().Physical()) {
		const auto index = column.Physical().index;
		if (key.count(index)) {
			continue;
		}
		result.generated = result.generated || column.Generated();
		if (listed.empty() || column.Generated() || named.count(index)) {
			result.columns.push_back(column.Physical());
		} else {
			result.whole_row = false;
		}
	}
	return result;
}

static bool ReadsOnly(const ParsedExpression &expr, TableCatalogEntry &table, const irs::containers::NodeHashSet<column_t> &columns) {
	const auto everything = columns.size() == table.GetColumns().PhysicalColumnCount();
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::STAR:
	case ExpressionClass::SUBQUERY:
		return everything;
	case ExpressionClass::COLUMN_REF: {
		auto &name = expr.Cast<ColumnRefExpression>().GetColumnName();
		if (!table.ColumnExists(name)) {
			return false;
		}
		auto &column = table.GetColumn(name);
		return column.Generated() ? everything : columns.count(column.Physical().index) != 0;
	}
	default:
		break;
	}
	bool only = true;
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](const ParsedExpression &child) { only = only && ReadsOnly(child, table, columns); });
	return only;
}

static std::unique_ptr<ParsedExpression> ProposedValue(const ColumnDefinition &column, bool key) {
	std::unique_ptr<ParsedExpression> value = std::make_unique<ColumnRefExpression>(column.Name(), "excluded");
	auto &type = column.Type();
	if (!TypeExpression::CanRepresent(type)) {
		return value;
	}
	value = std::make_unique<CastExpression>(TypeExpression::Bound(type), std::move(value));
	if (type.id() != LogicalTypeId::VARCHAR || (type.HasAlias() && !key)) {
		return value;
	}
	auto collation = StringType::GetCollation(type);
	return std::make_unique<CollateExpression>(std::string(key && collation.empty() ? "binary" : collation), std::move(value));
}

static optional_ptr<const ColumnDefinition> ProposedColumn(const Identifier &name, const ColumnList &columns) {
	if (columns.ColumnExists(name)) {
		return columns.GetColumn(name);
	}
	for (auto &column : columns.Physical()) {
		if (column.Name() == name) {
			return column;
		}
	}
	return nullptr;
}

static void CastProposedValues(std::unique_ptr<ParsedExpression> &expr, const ColumnList &columns, bool by_position,
                               absl::FunctionRef<bool(const ColumnDefinition &)> unknown) {
	const auto proposed_value = [&](const ColumnDefinition &column) {
		if (unknown(column)) {
			throw BinderException("Cannot read excluded.\"%s\": the INSERT leaves the column to the default of an "
			                      "attached table",
			                      column.Name().GetIdentifierName());
		}
		return ProposedValue(column, false);
	};
	if (expr->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		auto &names = expr->Cast<ColumnRefExpression>().ColumnNames();
		if (names.size() < 2 || names[0] != "excluded") {
			return;
		}
		const auto column = ProposedColumn(names[1], columns);
		if (!column) {
			return;
		}
		auto value = proposed_value(*column);
		for (auto &field : names | std::views::drop(2)) {
			value = ColumnQualifier::CreateStructExtract(std::move(value), field);
		}
		expr = std::move(value);
		return;
	}
	if (expr->GetExpressionClass() == ExpressionClass::POSITIONAL_REFERENCE) {
		const auto index = expr->Cast<PositionalReferenceExpression>().Index();
		if (by_position && index > 0 && index <= columns.PhysicalColumnCount()) {
			expr = proposed_value(columns.GetColumn(PhysicalIndex(index - 1)));
		}
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(*expr, [&](std::unique_ptr<ParsedExpression> &child) {
		CastProposedValues(child, columns, by_position, unknown);
	});
}

std::unique_ptr<MergeIntoStatement> Binder::GenerateMergeInto(InsertQueryNode &node, TableCatalogEntry &table,
                                                         std::unique_ptr<TableRef> source,
                                                         const physical_index_vector_t<idx_t> &column_index_map) {
	D_ASSERT(node.on_conflict_info);

	auto &on_conflict_info = *node.on_conflict_info;
	auto merge_into = std::make_unique<MergeIntoStatement>();
	// set up the target table
	std::string table_name = !node.table_ref->alias.empty() ? node.table_ref->alias.GetIdentifierName()
	                                                   : node.qualified_name.Name().GetIdentifierName();
	merge_into->node->target = std::move(node.table_ref);

	auto storage_info = table.GetStorageInfo(context);
	auto &columns = table.GetColumns();
	auto arbiters = ConflictArbiters(on_conflict_info, table, storage_info);
	const auto per_row = table.catalog.SupportsInsertOnConflict();
	const bool remote_defaults = table.catalog.Supports(RemoteCapability::APPLY_DEFAULTS);
	const auto omitted = [&](const ColumnDefinition &column) {
		return remote_defaults && !column_index_map.empty() &&
		       column_index_map[column.Physical()] == DConstants::INVALID_INDEX;
	};
	const auto unknown = [&](const ColumnDefinition &column) {
		return omitted(column) && column.Category() == TableColumnType::REMOTE_DEFAULT;
	};
	// set up the columns on which to join
	std::vector<std::vector<Identifier>> all_distinct_on_columns;
	if (on_conflict_info.indexed_columns.empty()) {
		if (arbiters.empty()) {
			throw BinderException("There are no UNIQUE/PRIMARY KEY constraints that refer to this table, specify ON "
			                      "CONFLICT columns manually");
		}
		if (arbiters.size() != 1 && on_conflict_info.action_type != OnConflictAction::NOTHING) {
			// When no conflict target is provided, and the action type is UPDATE,
			// we only allow the operation when only a single Index exists
			throw BinderException("Conflict target has to be provided for a DO UPDATE operation when the table has "
			                      "multiple UNIQUE/PRIMARY KEY constraints");
		}
	}
	std::erase_if(arbiters, [&](const auto &key) {
		bool known = true;
		for (auto &column : columns.Physical()) {
			if (!key.contains(column.Physical().index) || !omitted(column)) {
				continue;
			}
			if (unknown(column) && column.DefaultSQL().IsNull()) {
				throw BinderException("ON CONFLICT cannot check the key column \"%s\": the INSERT leaves it to the "
				                      "default of an attached table",
				                      column.Name().GetIdentifierName());
			}
			known = known && column.HasDefaultValue();
		}
		return !known;
	});
	if (on_conflict_info.indexed_columns.empty() || !absl::EqualsIgnoreCase(table_name, "excluded")) {
		std::vector<std::unique_ptr<ParsedExpression>> join_conditions;
		for (auto &indexed_columns : arbiters) {
			std::vector<std::unique_ptr<ParsedExpression>> and_children;
			std::vector<Identifier> distinct_on_columns;
			for (auto &column : columns.Physical()) {
				if (!indexed_columns.count(column.Physical().index)) {
					continue;
				}
				std::unique_ptr<ParsedExpression> lhs = std::make_unique<ColumnRefExpression>(column.Name(), Identifier(table_name));
				if (column.Type().id() == LogicalTypeId::VARCHAR && StringType::GetCollation(column.Type()).empty()) {
					lhs = std::make_unique<CollateExpression>("binary", std::move(lhs));
				}
				auto rhs = ProposedValue(column, true);
				auto new_condition =
				    std::make_unique<ComparisonExpression>(ExpressionType::COMPARE_EQUAL, std::move(lhs), std::move(rhs));
				and_children.push_back(std::move(new_condition));
				distinct_on_columns.emplace_back(column.Name());
			}
			if (!per_row) {
				all_distinct_on_columns.push_back(std::move(distinct_on_columns));
			}
			join_conditions.push_back(ConjunctionExpression::Conjoin(std::move(and_children)));
		}
		if (join_conditions.empty()) {
			join_conditions.push_back(ConstantExpression::FromValue(Value::BOOLEAN(false)));
		}
		std::unique_ptr<ParsedExpression> join_condition;
		if (join_conditions.size() == 1) {
			join_condition = std::move(join_conditions[0]);
		} else {
			// OR together
			join_condition =
			    std::make_unique<ConjunctionExpression>(ExpressionType::CONJUNCTION_OR, std::move(join_conditions));
		}
		merge_into->node->join_condition = std::move(join_condition);
	} else {
		if (!per_row && !arbiters.empty()) {
			all_distinct_on_columns.emplace_back(on_conflict_info.indexed_columns);
		}
		merge_into->node->using_columns = on_conflict_info.indexed_columns;
	}

	if (source) {
		auto select_stmt = std::make_unique<SelectStatement>();
		auto select_node = std::make_unique<SelectNode>();
		select_node->select_list.push_back(std::make_unique<StarExpression>());
		select_node->from_table = std::move(source);
		select_stmt->node = std::move(select_node);
		source = std::make_unique<SubqueryRef>(std::move(select_stmt), "excluded");
	} else {
		source = std::make_unique<EmptyTableRef>();
	}
	if (node.column_order == InsertColumnOrder::INSERT_BY_POSITION) {
		// if we are inserting by position add the columns of the target table as an alias to the source
		if (!node.columns.empty() || node.default_values) {
			// we are not emitting all columns - set the column set as the set of aliases
			source->column_name_alias = node.columns;

			// now push another subquery that adds the default columns
			auto select_stmt = std::make_unique<SelectStatement>();
			auto select_node = std::make_unique<SelectNode>();
			identifier_set_t set_columns;
			for (auto &set_col : node.columns) {
				set_columns.insert(set_col);
			}

			for (auto &column : columns.Physical()) {
				auto &name = column.Name();
				std::unique_ptr<ParsedExpression> expr;
				if (set_columns.find(name) == set_columns.end()) {
					// column is not specified - at the default value
					expr = Binder::QualifiedDefaultValue(context, table, column);
				} else {
					// column is specified - add a reference to it
					expr = std::make_unique<ColumnRefExpression>(name);
				}
				select_node->select_list.push_back(std::move(expr));
			}
			select_node->from_table = std::move(source);
			select_stmt->node = std::move(select_node);

			source = std::make_unique<SubqueryRef>(std::move(select_stmt), "excluded");
		}
		// push all columns of the table as an alias
		for (auto &column : columns.Physical()) {
			source->column_name_alias.emplace_back(column.Name());
		}
	}
	// push DISTINCT ON(unique_columns)
	for (auto &distinct_on_columns : all_distinct_on_columns) {
		auto distinct_stmt = std::make_unique<SelectStatement>();
		auto select_node = std::make_unique<SelectNode>();
		auto distinct = std::make_unique<DistinctModifier>();
		for (auto &col : distinct_on_columns) {
			distinct->distinct_on_targets.push_back(ProposedValue(columns.GetColumn(col), true));
		}
		select_node->modifiers.push_back(std::move(distinct));
		select_node->select_list.push_back(std::make_unique<StarExpression>());
		select_node->from_table = std::move(source);
		distinct_stmt->node = std::move(select_node);
		source = std::make_unique<SubqueryRef>(std::move(distinct_stmt), "excluded");
	}

	merge_into->node->source = std::move(source);

	if (on_conflict_info.action_type == OnConflictAction::REPLACE) {
		D_ASSERT(!on_conflict_info.set_info);
		// For BY POSITION, create explicit SET information
		// For BY NAME, leave it empty and let bind_merge_into handle it automatically
		if (node.column_order != InsertColumnOrder::INSERT_BY_NAME) {
			on_conflict_info.set_info = CreateSetInfoForReplace(table, node, storage_info);
		}
		on_conflict_info.action_type = OnConflictAction::UPDATE;
	}
	// now set up the merge actions
	// first set up the base (insert) action when not matched
	auto insert_action = std::make_unique<MergeIntoAction>();
	insert_action->action_type = MergeActionType::MERGE_INSERT;
	insert_action->column_order = node.column_order;
	insert_action->on_conflict_update = per_row;
	if (remote_defaults && node.column_order == InsertColumnOrder::INSERT_BY_POSITION) {
		for (auto &column : columns.Physical()) {
			if (omitted(column)) {
				insert_action->expressions.push_back(std::make_unique<DefaultExpression>());
			} else {
				insert_action->expressions.push_back(std::make_unique<ColumnRefExpression>(column.Name(), "excluded"));
			}
		}
	}

	merge_into->node->actions[MergeActionCondition::WHEN_NOT_MATCHED_BY_TARGET].push_back(std::move(insert_action));

	if (on_conflict_info.action_type == OnConflictAction::UPDATE) {
		// when doing UPDATE set up the when matched action
		auto update_action = std::make_unique<MergeIntoAction>();
		update_action->exclude_columns = GetConflictColumnNames(storage_info, table);
		update_action->action_type = MergeActionType::MERGE_UPDATE;
		update_action->column_order = node.column_order;
		update_action->on_conflict_update = per_row;
		if (on_conflict_info.set_info) {
			const bool by_position = node.column_order == InsertColumnOrder::INSERT_BY_POSITION;
			idx_t set_index = 0;
			for (auto &col : on_conflict_info.set_info->expressions) {
				std::vector<identifier_set_t> lambda_params;
				DoUpdateSetQualify(col, table_name, lambda_params);
				auto &name = on_conflict_info.set_info->columns[set_index++];
				if (!col->Equals(ColumnRefExpression(name, "excluded"))) {
					CastProposedValues(col, columns, by_position, unknown);
				} else if (columns.ColumnExists(name) && omitted(columns.GetColumn(name))) {
					col = std::make_unique<DefaultExpression>();
				}
			}
			if (on_conflict_info.set_info->condition) {
				std::vector<identifier_set_t> lambda_params;
				DoUpdateSetQualify(on_conflict_info.set_info->condition, table_name, lambda_params);
				CastProposedValues(on_conflict_info.set_info->condition, columns, by_position, unknown);
				update_action->condition = std::move(on_conflict_info.set_info->condition);
			}
			update_action->update_info = std::move(on_conflict_info.set_info);
		}

		merge_into->node->actions[MergeActionCondition::WHEN_MATCHED].push_back(std::move(update_action));
	}

	// move over extra properties
	merge_into->node->returning_list = std::move(node.returning_list);
	return merge_into;
}

BoundStatement Binder::Bind(InsertStatement &stmt) {
	return Bind(*stmt.node);
}

BoundStatement Binder::BindNode(InsertQueryNode &node) {
	BoundStatement result;
	result.names = {"Count"};
	result.types = {LogicalType::BIGINT};

	node.qualified_name = BindTableName(node.qualified_name);
	EntryLookupInfo table_lookup(CatalogType::TABLE_ENTRY, node.qualified_name);
	auto &table_entry = *entry_retriever.GetEntry(AclMode::NoRights, table_lookup, OnEntryNotFound::THROW_EXCEPTION);
	if (table_entry.type != CatalogType::TABLE_ENTRY) {
		throw CatalogException("%s is not an %s", node.qualified_name.Name().GetIdentifierName(),
		                       TableCatalogEntry::Name);
	}
	auto &table = table_entry.Cast<TableCatalogEntry>();

	// SereneDB fork: a zero-physical-column table (CREATE TABLE t();) has no columns to
	// materialize a row into, so INSERT ... DEFAULT VALUES is rejected here (PostgreSQL allows it).
	if (node.default_values && table.GetColumns().PhysicalColumnCount() == 0) {
		throw NotImplementedException("cannot insert into table %s with no columns", table.name);
	}

	if (auto expanded = TryExpandTriggers(node, table, TriggerEventType::INSERT_EVENT)) {
		return std::move(*expanded);
	}
	if (auto expanded = TryExpandRowTriggers(node, node.returning_list, table, TriggerEventType::INSERT_EVENT)) {
		return std::move(*expanded);
	}

	const auto target = NewRelationChecks();

	auto values_list = node.GetValuesList();
	if (node.column_order == InsertColumnOrder::INSERT_BY_NAME) {
		if (values_list) {
			throw BinderException("INSERT BY NAME can only be used when inserting from a SELECT statement");
		}
		if (node.default_values) {
			throw BinderException("INSERT BY NAME cannot be combined with with DEFAULT VALUES");
		}
		if (!node.columns.empty()) {
			throw BinderException("INSERT BY NAME cannot be combined with an explicit column list");
		}
	}
	BoundStatement root_select;
	std::shared_ptr<Binder> select_binder;
	const auto bind_select = [&]() {
		select_binder = Binder::CreateBinder(context, this);
		root_select = select_binder->Bind(*node.select_statement);
	};
	if (node.column_order == InsertColumnOrder::INSERT_BY_NAME) {
		D_ASSERT(node.select_statement);
		bind_select();
		node.columns = root_select.names;
	}
	physical_index_vector_t<idx_t> column_index_map;
	std::vector<LogicalIndex> named_column_map;
	std::vector<LogicalType> expected_types;
	BindInsertColumnList(table, node.columns, node.default_values, named_column_map, expected_types,
	                     column_index_map);
	if (node.select_statement && !values_list) {
		for (auto &col_idx : named_column_map) {
			auto &col = table.GetColumn(col_idx);
			if (col.Generated()) {
				throw BinderException("Cannot insert into a generated column \"%s\"", col.Name().GetIdentifierName());
			}
		}
	}
	ExpandDefaultInValuesList(node, table, values_list, named_column_map, column_index_map);
	if (node.select_statement) {
		if (!select_binder) {
			bind_select();
		}
		CheckInsertColumnCountMismatch(named_column_map.size(), root_select.types.size(), !node.columns.empty(),
		                               table.name);
	}
	RequireColumns(table, target, AclMode::Insert, named_column_map);

	auto action_type = OnConflictAction::THROW;
	irs::containers::NodeHashSet<column_t> on_conflict_filter;
	std::vector<PhysicalIndex> set_columns;
	bool replace_in_place = false;
	if (node.on_conflict_info) {
		auto &on_conflict_info = *node.on_conflict_info;
		bool merge = true;
		if (table.catalog.SupportsInsertOnConflict() && on_conflict_info.action_type != OnConflictAction::UPDATE) {
			auto arbiters = ConflictArbiters(on_conflict_info, table, table.GetStorageInfo(context));
			auto &columns = table.GetColumns();
			const auto logical = [&](column_t column) {
				return columns.GetColumn(PhysicalIndex(column)).Logical();
			};
			if (on_conflict_info.action_type == OnConflictAction::NOTHING) {
				merge = false;
				if (!on_conflict_info.indexed_columns.empty()) {
					RequireColumns(table, target, AclMode::Select, std::views::transform(arbiters[0], logical));
				}
				if (!arbiters.empty()) {
					action_type = OnConflictAction::NOTHING;
					if (!on_conflict_info.indexed_columns.empty()) {
						on_conflict_filter = std::move(arbiters[0]);
					}
				}
			} else if (arbiters.size() == 1) {
				auto &key = arbiters[0];
				auto replaced = GetReplacedColumns(table, node.columns, key);
				const auto [in_place, exact_key] =
				    table.catalog.GetConflictReplace(context, table, key, replaced.columns);
				irs::containers::NodeHashSet<column_t> stored;
				for (auto &column : replaced.columns) {
					stored.insert(column.index);
				}
				if (exact_key) {
					stored.insert(key.begin(), key.end());
				}
				if ((replaced.whole_row || !replaced.generated) && (in_place || (replaced.whole_row && exact_key)) &&
				    absl::c_all_of(node.returning_list, [&](const std::unique_ptr<ParsedExpression> &expr) {
					    return ReadsOnly(*expr, table, stored);
				    })) {
					RequireColumns(table, target, AclMode::Select, std::views::transform(key, logical));
					RequireColumns(table, target, AclMode::Update,
					               replaced.columns | std::views::filter([&](PhysicalIndex column) {
						               return columns.GetColumn(column).Category() != TableColumnType::GENERATED_STORED;
					               }) | std::views::transform([&](PhysicalIndex column) {
						               return columns.GetColumn(column).Logical();
					               }));
					merge = false;
					action_type = OnConflictAction::REPLACE;
					on_conflict_filter = std::move(key);
					set_columns = std::move(replaced.columns);
					replace_in_place = in_place;
				}
			}
		}
		if (merge) {
			// generate a MERGE INTO statement and bind it instead
			std::unique_ptr<TableRef> source;
			if (select_binder) {
				auto excluded = Binder::CreateBinder(context, this);
				excluded->bind_context.AddGenericBinding(root_select.plan->GetRootIndex(), "excluded",
				                                         root_select.names, root_select.types);
				source = std::make_unique<BoundRefWrapper>(std::move(root_select), std::move(excluded));
			}
			auto merge_into = GenerateMergeInto(node, table, std::move(source), column_index_map);
			return BindNode(*merge_into->node, true);
		}
	}
	if (select_binder) {
		MoveCorrelatedExpressions(*select_binder);
	}
	if (!table.temporary) {
		// inserting into a non-temporary table: alters underlying database
		DatabaseModificationType modification_type = DatabaseModificationType::INSERT_DATA;
		GetStatementProperties().RegisterDBModify(table.GetStorageCatalog(context), context, modification_type);
	}

	auto insert = std::make_unique<LogicalInsert>(table, GenerateTableIndex());
	insert->action_type = action_type;
	insert->on_conflict_filter = std::move(on_conflict_filter);
	insert->set_columns = std::move(set_columns);
	insert->replace_in_place = replace_in_place;
	insert->expected_types = std::move(expected_types);

	// bind the default values
	BindDefaultValues(table, insert->bound_defaults, [&](const ColumnDefinition &column) {
		return column_index_map.empty() || column_index_map[column.Physical()] == DConstants::INVALID_INDEX;
	});
	insert->bound_constraints = BindConstraints(table);
	RequireIndexCalls(table, target, nullptr);
	if (!node.select_statement && !node.default_values) {
		result.plan = std::move(insert);
		return result;
	}

	// parse select statement and add to logical plan
	std::unique_ptr<LogicalOperator> root;
	if (node.select_statement) {
		auto source_types = root_select.types;
		auto target_types = insert->expected_types;
		root_select.plan = ResolveInputProjection(*insert, column_index_map, std::move(root_select.plan), source_types);
		target_types.clear();
		for (auto &column : table.GetColumns().Physical()) {
			target_types.push_back(column.Type());
		}
		source_types.clear();
		for (auto &expr : root_select.plan->expressions) {
			source_types.push_back(expr->GetReturnType());
		}
		root = CastLogicalOperatorToTypes(source_types, target_types, std::move(root_select.plan));
	} else {
		root = std::make_unique<LogicalDummyScan>(GenerateTableIndex());
		if (node.default_values) {
			root = ResolveInputProjection(*insert, column_index_map, std::move(root), {});
		}
	}
	if (table.catalog.Supports(RemoteCapability::APPLY_DEFAULTS)) {
		insert->columns = EraseOmitted(column_index_map, root->expressions);
		if (insert->columns.empty()) {
			root = std::move(root->children[0]);
		}
	}

	insert->AddChild(std::move(root));
	if (!node.returning_list.empty()) {
		insert->return_chunk = true;
		auto insert_table_index = GenerateTableIndex();
		insert->table_index = insert_table_index;
		std::unique_ptr<LogicalOperator> index_as_logicaloperator = std::move(insert);

		return BindReturning(node, std::move(node.returning_list), table, target,
		                     node.table_ref ? node.table_ref->alias : Identifier(), insert_table_index,
		                     std::move(index_as_logicaloperator));
	}

	D_ASSERT(result.types.size() == result.names.size());
	result.plan = std::move(insert);

	auto &properties = GetStatementProperties();
	properties.result_eagerness = ResultEagerness::FORCED;
	if (!IsInsideSubquery()) {
		properties.return_type = StatementReturnType::CHANGED_ROWS;
	}
	return result;
}

} // namespace duckdb
