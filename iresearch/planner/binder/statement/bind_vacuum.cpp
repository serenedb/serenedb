#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/statement/vacuum_statement.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_vacuum.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/permissions.hpp"
#include "iresearch/main/client_context.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

void Binder::BindVacuumTable(LogicalVacuum &vacuum) {
	auto &info = vacuum.GetInfo();
	if (!info.has_table) {
		return;
	}

	auto bound_table = BindTarget(*info.ref, TableRefUse::UTILITY_TARGET);
	if (bound_table.plan->type != LogicalOperatorType::LOGICAL_GET) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE), ERR_MSG("Can only vacuum or analyze base tables"));
	}
	auto &get = bound_table.plan->Cast<LogicalGet>();
	auto table_ptr = get.GetTable();
	if (!table_ptr) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE), ERR_MSG("Can only vacuum or analyze base tables"));
	}
	auto &table = *table_ptr;
	auto &base_ref = info.ref->Cast<BaseTableRef>();
	if (!Check<AclMode::Maintain>(context, CheckAs(), table)) {
		context.WarnUser(absl::StrCat("permission denied to ", info.options.vacuum ? "vacuum" : "analyze", " \"",
		                              base_ref.Table().GetIdentifierName(), "\", skipping it"));
		info.has_table = false;
		info.columns.clear();
		return;
	}

	// Bind columns against the name the table ref was bound under, not the
	// catalog entry's name: for facade tables the resolved entry is the hidden
	// store table (a different, qualified name), so table.name would not match
	// the binding alias.
	auto &binding_name = info.ref->alias.empty() ? base_ref.Table() : info.ref->alias;

	auto &columns = info.columns;
	if (columns.empty()) {
		// Empty means ALL columns should be vacuumed/analyzed
		for (auto &col : table.GetColumns().Physical()) {
			columns.emplace_back(col.GetName());
		}
	}

	identifier_set_t column_name_set;
	std::vector<Identifier> non_generated_column_names;
	for (auto &col_name : columns) {
		if (column_name_set.count(col_name) > 0) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
			                ERR_MSG("cannot vacuum or analyze the same column twice, i.e., there is a duplicate entry in "
			                        "the list of column names"));
		}
		column_name_set.insert(col_name);
		if (!table.ColumnExists(col_name)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
			                ERR_MSG("Column with name ", SQLQuotedIdentifier::ToString(col_name), " does not exist"));
		}
		auto &col = table.GetColumn(col_name);
		// ignore generated column
		if (col.Generated()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("cannot vacuum or analyze generated column ",
			                        SQLQuotedIdentifier::ToString(col.GetName()),
			                        " - specify non-generated columns to vacuum or analyze"));
		}
		non_generated_column_names.emplace_back(col_name);
		ColumnRefExpression colref(col_name, binding_name);
		auto result = bind_context.BindColumn(colref, 0);
		if (result.HasError()) {
			result.error.Throw();
		}
	}
	info.columns = non_generated_column_names;
}

BoundStatement Binder::Bind(VacuumStatement &stmt) {
	BoundStatement result;

	auto vacuum = std::make_unique<LogicalVacuum>(std::move(stmt.info));
	BindVacuumTable(*vacuum);

	result.names = {"Success"};
	result.types = {LogicalType::BOOLEAN};
	result.plan = std::move(vacuum);

	auto &properties = GetStatementProperties();
	properties.return_type = StatementReturnType::NOTHING;
	return result;
}

} // namespace duckdb
