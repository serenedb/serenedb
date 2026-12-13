#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/statement/reindex_statement.hpp"
#include "iresearch/parser/statement/vacuum_statement.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_vacuum.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/permissions.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/main/client_context.hpp"

namespace duckdb {

void Binder::BindVacuumTable(LogicalVacuum &vacuum) {
	auto &info = vacuum.GetInfo();
	if (!info.has_table) {
		return;
	}

	auto bound_table = BindTarget(*info.ref, TableRefUse::UTILITY_TARGET);
	if (bound_table.plan->type != LogicalOperatorType::LOGICAL_GET) {
		throw BinderException("Can only vacuum or analyze base tables");
	}
	auto &get = bound_table.plan->Cast<LogicalGet>();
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
	}
	info.columns = non_generated_column_names;
}

BoundStatement Binder::Bind(VacuumStatement &stmt) {
	auto &info = *stmt.info;
	if (!info.options.serenedb_option.empty()) {
		vector<unique_ptr<ParsedExpression>> arguments;
		arguments.push_back(ConstantExpression::String(info.options.serenedb_option));
		if (info.ref) {
			auto &name = info.ref->Cast<BaseTableRef>().GetQualifiedName();
			arguments.push_back(ConstantExpression::String(name.Name().GetIdentifierName()));
			arguments.push_back(ConstantExpression::String(name.Schema().GetIdentifierName()));
			arguments.push_back(ConstantExpression::String(name.Catalog().GetIdentifierName()));
		}
		return BindMaintenanceCall("sdb_vacuum", std::move(arguments));
	}

	BoundStatement result;

	auto vacuum = make_uniq<LogicalVacuum>(std::move(stmt.info));
	BindVacuumTable(*vacuum);

	result.names = {"Success"};
	result.types = {LogicalType::BOOLEAN};
	result.plan = std::move(vacuum);

	auto &properties = GetStatementProperties();
	properties.return_type = StatementReturnType::NOTHING;
	return result;
}

BoundStatement Binder::Bind(ReindexStatement &stmt) {
	vector<unique_ptr<ParsedExpression>> path;
	for (auto &part : stmt.index.Path()) {
		path.push_back(ConstantExpression::String(part.GetIdentifierName()));
	}
	return BindMaintenanceCall("sdb_reindex", std::move(path));
}

} // namespace duckdb
