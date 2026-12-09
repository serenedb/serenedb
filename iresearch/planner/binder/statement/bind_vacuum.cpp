#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/statement/vacuum_statement.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/operator/logical_vacuum.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/permissions.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/main/client_context.hpp"

namespace duckdb {

void Binder::BindVacuumTable(LogicalVacuum &vacuum, unique_ptr<LogicalOperator> &root) {
	auto &info = vacuum.GetInfo();
	if (!info.has_table) {
		return;
	}

	D_ASSERT(vacuum.column_id_map.empty());

	auto bound_table = BindTarget(*info.ref, TableRefUse::UTILITY_TARGET);
	if (bound_table.plan->type != LogicalOperatorType::LOGICAL_GET) {
		throw BinderException("Can only vacuum or analyze base tables");
	}
	auto table_scan = std::move(bound_table.plan);
	auto &get = table_scan->Cast<LogicalGet>();
	auto table_ptr = get.GetTable();
	if (!table_ptr) {
		throw BinderException("Can only vacuum or analyze base tables");
	}
	auto &table = *table_ptr;
	auto &base_ref = info.ref->Cast<BaseTableRef>();
	if (!Check<AclMode::Maintain>(context, CheckAs(), table)) {
		context.WarnUser(StringUtil::Format("permission denied to %s \"%s\", skipping it",
		                                    info.options.vacuum ? "vacuum" : "analyze",
		                                    base_ref.Table().GetIdentifierName()));
		info.has_table = false;
		info.columns.clear();
		return;
	}

	// Bind columns against the name the table ref was bound under, not the
	// catalog entry's name: for facade tables the resolved entry is the hidden
	// store table (a different, qualified name), so table.name would not match
	// the binding alias.
	auto &binding_name = info.ref->alias.empty() ? base_ref.Table() : info.ref->alias;

	vector<unique_ptr<Expression>> select_list;
	auto &columns = info.columns;
	if (columns.empty()) {
		// Empty means ALL columns should be vacuumed/analyzed
		for (auto &col : table.GetColumns().Physical()) {
			columns.emplace_back(col.GetName());
		}
	}

	identifier_set_t column_name_set;
	vector<Identifier> non_generated_column_names;
	for (auto &col_name : columns) {
		if (column_name_set.count(col_name) > 0) {
			throw BinderException("cannot vacuum or analyze the same column twice, i.e., there is a duplicate entry in "
			                      "the list of column names");
		}
		column_name_set.insert(col_name);
		if (!table.ColumnExists(col_name)) {
			throw BinderException("Column with name %s does not exist", col_name);
		}
		auto &col = table.GetColumn(col_name);
		// ignore generated column
		if (col.Generated()) {
			throw BinderException(
			    "cannot vacuum or analyze generated column %s - specify non-generated columns to vacuum or analyze",
			    col.GetName());
		}
		non_generated_column_names.emplace_back(col_name);
		ColumnRefExpression colref(col_name, binding_name);
		auto result = bind_context.BindColumn(colref, 0);
		if (result.HasError()) {
			result.error.Throw();
		}
		select_list.push_back(std::move(result.expression));
	}
	info.columns = non_generated_column_names;
	if (!table.IsDuckTable()) {
		return;
	}
	vacuum.SetTable(table);

	auto &column_ids = get.GetColumnIds();
	D_ASSERT(select_list.size() == column_ids.size());
	D_ASSERT(info.columns.size() == column_ids.size());
	for (idx_t i = 0; i < column_ids.size(); i++) {
		vacuum.column_id_map[i] = table.GetColumns().LogicalToPhysical(column_ids[i].ToLogical()).index;
	}

	auto projection = make_uniq<LogicalProjection>(GenerateTableIndex(), std::move(select_list));
	projection->children.push_back(std::move(table_scan));

	root = std::move(projection);
}

BoundStatement Binder::Bind(VacuumStatement &stmt) {
	BoundStatement result;

	unique_ptr<LogicalOperator> root;

	auto vacuum = make_uniq<LogicalVacuum>(std::move(stmt.info));
	BindVacuumTable(*vacuum, root);
	if (root) {
		vacuum->children.push_back(std::move(root));
	}

	result.names = {"Success"};
	result.types = {LogicalType::BOOLEAN};
	result.plan = std::move(vacuum);

	auto &properties = GetStatementProperties();
	properties.return_type = StatementReturnType::NOTHING;
	return result;
}

} // namespace duckdb
