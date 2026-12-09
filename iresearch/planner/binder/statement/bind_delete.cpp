#include "iresearch/parser/statement/delete_statement.hpp"
#include "iresearch/parser/query_node/delete_query_node.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression_binder/where_binder.hpp"
#include "iresearch/planner/expression_binder/returning_binder.hpp"
#include "iresearch/planner/operator/logical_delete.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_cross_product.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/dependency_manager.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/parser/constraints/foreign_key_constraint.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/storage/data_table.hpp"

namespace duckdb {

BoundStatement Binder::Bind(DeleteStatement &stmt) {
	return Bind(*stmt.node);
}

vector<QualifiedName> Binder::TruncateIdentitySequences(ClientContext &context, TableCatalogEntry &table) {
	vector<QualifiedName> result;
	auto &catalog = table.ParentCatalog();
	auto transaction = catalog.GetCatalogTransaction(context);
	for (auto &owned : catalog.OwnedEntries(transaction, table)) {
		auto &entry = owned.get();
		result.push_back(
		    QualifiedName::FromCatalogSchema(catalog.GetName(), entry.ParentSchemaPath(transaction), entry.name));
	}
	return result;
}

vector<idx_t> Binder::BindTruncateGroup(DeleteQueryNode &node, TableCatalogEntry &table) {
	vector<idx_t> group {table.oid};
	for (auto &target : node.truncate_group) {
		auto name = BindTableName(entry_retriever, target->Cast<BaseTableRef>().GetQualifiedName());
		group.push_back(entry_retriever.GetEntry<TableCatalogEntry>(AclMode::NoRights, name).oid);
	}
	for (auto &entry : table.ReferencingTables(context)) {
		auto &referencing = entry.get();
		if (std::find(group.begin(), group.end(), referencing.oid) != group.end()) {
			continue;
		}
		auto extra_info = Exception::InitializeExtraInfo("UNSUPPORTED", optional_idx());
		if (entry_retriever.Shows(referencing)) {
			extra_info["detail"] =
			    StringUtil::Format("Table \"%s\" references \"%s\".", referencing.name.GetIdentifierName(),
			                       table.name.GetIdentifierName());
			extra_info["hint"] =
			    StringUtil::Format("Truncate table \"%s\" at the same time, or use TRUNCATE ... CASCADE.",
			                       referencing.name.GetIdentifierName());
		} else {
			extra_info["detail"] =
			    StringUtil::Format("Another table references \"%s\".", table.name.GetIdentifierName());
		}
		throw CatalogException(extra_info, "cannot truncate a table referenced in a foreign key constraint");
	}
	return group;
}

BoundStatement Binder::BindNode(DeleteQueryNode &node) {
	// visit the table reference
	auto bound_table =
	    BindTarget(*node.table, TableRefUse::DML_TARGET, node.is_truncate ? AclMode::Truncate : AclMode::Delete);
	auto root = std::move(bound_table.plan);
	if (root->type != LogicalOperatorType::LOGICAL_GET) {
		throw BinderException("Can only delete from base table");
	}
	auto &get = root->Cast<LogicalGet>();
	auto table_ptr = get.GetTable();
	if (!table_ptr) {
		throw BinderException("Can only delete from base table");
	}
	if (get.function.verify_dml_target) {
		get.function.verify_dml_target(context, get.bind_data.get());
	}
	auto &table = *table_ptr;
	const auto target = NewRelationChecks();

	if (auto expanded = TryExpandTriggers(node, table, TriggerEventType::DELETE_EVENT)) {
		return std::move(*expanded);
	}
	if (auto expanded = TryExpandRowTriggers(node, node.returning_list, table, TriggerEventType::DELETE_EVENT)) {
		return std::move(*expanded);
	}

	if (!table.temporary) {
		// delete from persistent table: not read only!
		auto &properties = GetStatementProperties();
		properties.RegisterDBModify(table.GetStorageCatalog(context), context, DatabaseModificationType::DELETE_DATA);
	}

	// plan any tables from the various using clauses
	if (!node.using_clauses.empty()) {
		unique_ptr<LogicalOperator> child_operator;
		for (auto &using_clause : node.using_clauses) {
			// bind the using clause
			auto using_binder = Binder::CreateBinder(context, this);
			auto op = using_binder->Bind(*using_clause);
			if (child_operator) {
				// already bound a child: create a cross product to unify the two
				child_operator = LogicalCrossProduct::Create(std::move(child_operator), std::move(op.plan));
			} else {
				child_operator = std::move(op.plan);
			}
			bind_context.AddContext(std::move(using_binder->bind_context));
		}
		if (child_operator) {
			root = LogicalCrossProduct::Create(std::move(root), std::move(child_operator));
		}
	}

	// project any additional columns required for the condition
	unique_ptr<Expression> condition;
	if (node.condition) {
		WhereBinder binder(*this, context);
		condition = binder.Bind(node.condition);

		PlanSubqueries(condition, root);
		auto filter = make_uniq<LogicalFilter>(std::move(condition));
		filter->AddChild(std::move(root));
		root = std::move(filter);
	}
	// create the delete node
	auto del = make_uniq<LogicalDelete>(table, GenerateTableIndex());
	del->bound_constraints = BindConstraints(table);
	del->row_id_handling = node.using_clauses.empty() ? RowIdHandling::ASSUME_UNIQUE : RowIdHandling::KEEP_FIRST;
	del->is_truncate = node.is_truncate;
	if (node.is_truncate) {
		del->truncate_group = BindTruncateGroup(node, table);
	}

	auto is_duck_table = table.IsDuckTable();
	auto columns_as_expressions = is_duck_table || table.ParentCatalog().Compatibility() == SqlCompatibility::POSTGRES;
	if (columns_as_expressions) {
		// Bind the row id before the table columns so it remains the first delete expression.
		BindRowIdColumns(table, get, del->expressions);
	}

	// Add columns to the scan to avoid fetching by row ID in PhysicalDelete:
	// - If RETURNING: add all physical columns (for RETURNING projection)
	// - Else if unique or foreign key indexes exist: add only indexed columns (for delete index tracking)
	if (!node.returning_list.empty()) {
		// Add all physical columns for RETURNING
		if (columns_as_expressions) {
			BindDeleteReturningColumns(table, get, del->return_columns, del->expressions, get);
		} else {
			BindDeleteReturningColumns(table, get, del->return_columns);
		}
	} else if (is_duck_table) {
		// Only optimize for DuckDB tables (not attached external tables like SQLite)
		auto &storage = table.GetStorage();
		if (storage.HasDeleteIndexes()) {
			BindDeleteIndexColumns(table, get, del->return_columns, del->expressions, get);
		}
	}

	del->AddChild(std::move(root));

	if (!columns_as_expressions) {
		// Bind external table row IDs after the returning columns to preserve their scan layout.
		BindRowIdColumns(table, get, del->expressions);
	}

	if (!node.returning_list.empty()) {
		del->return_chunk = true;

		auto update_table_index = GenerateTableIndex();
		del->table_index = update_table_index;

		auto &returned_virtual_columns = del->returning_virtual_columns;
		unique_ptr<LogicalOperator> del_as_logicaloperator = std::move(del);
		// Include virtual columns (like rowid) so they can be referenced in RETURNING
		auto virtual_columns = table.GetVirtualColumns();
		return BindReturning(node, std::move(node.returning_list), table, target, node.table->alias, update_table_index,
		                     std::move(del_as_logicaloperator), std::move(virtual_columns), &returned_virtual_columns);
	}
	BoundStatement result;
	result.plan = std::move(del);
	result.names = {"Count"};
	result.types = {LogicalType::BIGINT};

	auto &properties = GetStatementProperties();
	properties.result_eagerness = ResultEagerness::FORCED;
	if (!IsInsideSubquery()) {
		properties.return_type = StatementReturnType::CHANGED_ROWS;
	}

	return result;
}

} // namespace duckdb
