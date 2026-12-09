#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/operator/logical_create_index.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/execution/operator/scan/physical_dummy_scan.hpp"
#include "iresearch/execution/operator/filter/physical_filter.hpp"
#include "iresearch/execution/operator/order/physical_order.hpp"
#include "iresearch/execution/operator/projection/physical_projection.hpp"
#include "iresearch/execution/operator/schema/physical_create_index.hpp"
#include "iresearch/execution/operator/scan/physical_table_scan.hpp"
#include "iresearch/function/table/table_scan.hpp"
#include "iresearch/catalog/catalog_entry/duck_table_entry.hpp"

namespace duckdb {

static PhysicalOperator &AddCreateIndex(PhysicalPlanGenerator &plan, LogicalCreateIndex &op, PhysicalOperator &prev,
                                        const IndexType &index_type, unique_ptr<IndexBuildBindData> bind_data,
                                        shared_ptr<idx_t> scan_row_end) {
	// Generic path: tables only; cast is safe.
	auto &cindex =
	    plan.Make<PhysicalCreateIndex>(op, op.table.Cast<TableCatalogEntry>(), op.info->column_ids, std::move(op.info),
	                                   std::move(op.unbound_expressions), op.estimated_cardinality, index_type,
	                                   std::move(bind_data), std::move(op.alter_table_info), std::move(scan_row_end));

	cindex.children.push_back(prev);
	return cindex;
}

static PhysicalOperator &AddFilter(PhysicalPlanGenerator &plan, LogicalCreateIndex &op, PhysicalOperator &prev) {
	auto cardinality = op.estimated_cardinality;

	auto filter_types = vector<LogicalType>();
	auto filter_exprs = vector<unique_ptr<Expression>>();

	for (idx_t i = 0; i < prev.types.size() - 1; i++) {
		filter_types.push_back(prev.types[i]);
		auto is_not_null_expr =
		    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN);
		auto bound_ref = make_uniq<BoundReferenceExpression>(prev.types[i], i);
		is_not_null_expr->GetChildrenMutable().push_back(std::move(bound_ref));

		filter_exprs.push_back(std::move(is_not_null_expr));
	}
	filter_types.push_back(LogicalType::ROW_TYPE);

	// filter operator
	auto &filter = plan.Make<PhysicalFilter>(std::move(filter_types), std::move(filter_exprs), cardinality);

	filter.children.push_back(prev);

	return filter;
}

static PhysicalOperator &AddProjection(PhysicalPlanGenerator &plan, LogicalCreateIndex &op, PhysicalOperator &prev) {
	auto cardinality = op.estimated_cardinality;

	// Create a project on on the indexed columns + rowid
	auto select_types = vector<LogicalType>();
	auto select_exprs = vector<unique_ptr<Expression>>();

	for (auto &expression : op.expressions) {
		select_types.push_back(expression->GetReturnType());
		select_exprs.push_back(std::move(expression));
	}

	auto rowid_column_index = op.info->scan_types.size() - 1;
	select_types.push_back(LogicalType::ROW_TYPE);
	select_exprs.push_back(make_uniq<BoundReferenceExpression>(LogicalType::ROW_TYPE, rowid_column_index));

	auto &select = plan.Make<PhysicalProjection>(std::move(select_types), std::move(select_exprs), cardinality);

	select.children.push_back(prev);

	return select;
}

static PhysicalOperator &AddSort(PhysicalPlanGenerator &plan, ClientContext &context, LogicalCreateIndex &op,
                                 PhysicalOperator &prev) {
	auto cardinality = op.estimated_cardinality;

	vector<BoundOrderByNode> orders;
	vector<idx_t> projections;
	for (idx_t i = 0; i < prev.types.size() - 1; i++) {
		auto col_expr = make_uniq_base<Expression, BoundReferenceExpression>(prev.types[i], i);
		orders.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_FIRST, std::move(col_expr));
		projections.emplace_back(i);
	}
	// add row id column to projections
	projections.emplace_back(prev.types.size() - 1);

	auto &sortby = plan.Make<PhysicalOrder>(context, prev.types, prev.types, std::move(orders), std::move(projections),
	                                        cardinality, true);

	sortby.children.push_back(prev);

	return sortby;
}

PhysicalOperator &PhysicalPlanGenerator::CreatePlan(LogicalCreateIndex &op) {
	// op.table is either a table or a view; for views, index_type->create_plan must be set.
	auto &schema = op.table.ParentSchema(context);
	auto entry =
	    schema.GetNameHolder(schema.GetCatalogTransaction(context), CatalogType::INDEX_ENTRY, op.info->GetIndexName());
	if (entry) {
		if (op.info->on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
			return Make<PhysicalDummyScan>(op.types, op.estimated_cardinality);
		}
		if (op.info->on_conflict != OnCreateConflict::REPLACE_ON_CONFLICT) {
			throw CatalogException::EntryAlreadyExists(entry->type, op.info->GetIndexName());
		}
		if (entry->type != CatalogType::INDEX_ENTRY) {
			throw CatalogException("Existing object %s is of type %s, trying to replace with type %s",
			                       op.info->GetIndexName(), CatalogTypeToString(entry->type),
			                       CatalogTypeToString(CatalogType::INDEX_ENTRY));
		}
	}

	// Ensure that all expressions contain valid scalar functions.
	// E.g., get_current_timestamp(), random(), and sequence values cannot be index keys.
	for (idx_t i = 0; i < op.unbound_expressions.size(); i++) {
		auto &expr = op.unbound_expressions[i];
		if (!expr->IsConsistent()) {
			throw BinderException("Index keys cannot contain expressions with side effects.");
		}
	}

	// If we get here and the index type is not valid index type, we throw an exception.
	const auto index_type = context.db->config.GetIndexTypes().FindByName(op.info->index_type);
	if (!index_type) {
		throw BinderException("Unknown index type: " + op.info->index_type);
	}

	// Add a dependency for the entire table on which we create the index.
	dependencies.AddDependency(op.table);
	D_ASSERT(op.info->scan_types.size() - 1 <= op.info->names.size());
	D_ASSERT(op.info->scan_types.size() - 1 <= op.info->column_ids.size());

	D_ASSERT(op.children.size() == 1);
	auto &scan = CreatePlan(*op.children[0]);

	// Index has a plan replacement function
	if (index_type->create_plan) {
		PlanIndexInput input(context, op, *this, scan, index_type->index_info);
		return index_type->create_plan(input);
	}

	return CreateDefaultIndexPlan(op, scan);
}

PhysicalOperator &PhysicalPlanGenerator::CreateDefaultIndexPlan(LogicalCreateIndex &op, PhysicalOperator &scan) {
	const auto index_type = context.db->config.GetIndexTypes().FindByName(op.info->index_type);
	D_ASSERT(index_type);
	// SCAN -> PROJECTION -> [FILTER] -> [SORT] -> CREATE INDEX
	if (op.table.type != CatalogType::TABLE_ENTRY) {
		throw BinderException("CREATE INDEX with the default index type only supports base tables.");
	}

	// "Bind" the index and determine if we need a sort.
	auto &duck_table = op.table.Cast<DuckTableEntry>();
	IndexBuildBindInput bind_input {context, duck_table, *op.info, op.unbound_expressions};
	auto bind_data = index_type->build_bind(bind_input);

	auto need_sort = false;
	if (index_type->build_sort) {
		IndexBuildSortInput sort_input {bind_data.get()};
		need_sort = index_type->build_sort(sort_input);
	}

	// CREATE INDEX and ALTER ADD UNIQUE skip NULL keys. ALTER ADD PRIMARY KEY must see NULLs to reject them.
	const auto is_add_primary_key = op.alter_table_info && op.info->constraint_type == IndexConstraintType::PRIMARY;
	auto need_filter = !is_add_primary_key;

	reference<PhysicalOperator> source(scan);
	while (source.get().type != PhysicalOperatorType::TABLE_SCAN && source.get().children.size() == 1) {
		source = source.get().children[0];
	}
	auto scan_row_end = make_shared_ptr<idx_t>(0);
	switch (source.get().type) {
	case PhysicalOperatorType::TABLE_SCAN:
		source.get().Cast<PhysicalTableScan>().bind_data->Cast<TableScanBindData>().create_index_row_end = scan_row_end;
		break;
	case PhysicalOperatorType::EMPTY_RESULT:
		*scan_row_end = duck_table.GetStorage().GetNextRowId();
		break;
	default:
		throw InternalException("CREATE INDEX plan does not read from a table scan");
	}

	// Construct the plan
	auto plan = &scan;
	plan = &AddProjection(*this, op, *plan);

	if (need_filter) {
		plan = &AddFilter(*this, op, *plan);
	}
	if (need_sort) {
		plan = &AddSort(*this, context, op, *plan);
	}
	plan = &AddCreateIndex(*this, op, *plan, *index_type, std::move(bind_data), std::move(scan_row_end));

	return *plan;
}

} // namespace duckdb
