#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/parser/statement/update_statement.hpp"
#include "iresearch/parser/query_node/update_query_node.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/tableref/bound_joinref.hpp"
#include "iresearch/planner/constraints/bound_check_constraint.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_default_expression.hpp"
#include "iresearch/planner/expression_binder/update_binder.hpp"
#include "iresearch/planner/expression_binder/where_binder.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/operator/logical_update.hpp"

#include <absl/algorithm/container.h>

#include <ranges>
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

void Binder::ExpandStoredGeneratedExpression(std::unique_ptr<ParsedExpression> &expr, TableCatalogEntry &table) {
	ExpandStoredGeneratedExpression(expr, table, [](const Identifier &) { return std::unique_ptr<ParsedExpression>(); });
}

void Binder::ExpandStoredGeneratedExpression(
    std::unique_ptr<ParsedExpression> &expr, TableCatalogEntry &table,
    absl::FunctionRef<std::unique_ptr<ParsedExpression>(const Identifier &)> substitute) {
	if (expr->GetExpressionClass() != ExpressionClass::COLUMN_REF) {
		ParsedExpressionIterator::EnumerateChildren(*expr, [&](std::unique_ptr<ParsedExpression> &child) {
			ExpandStoredGeneratedExpression(child, table, substitute);
		});
		return;
	}
	const auto &name = expr->Cast<ColumnRefExpression>().GetColumnName();
	if (auto replacement = substitute(name)) {
		expr = std::move(replacement);
		return;
	}
	// A reference to another generated column is inlined and expanded, so chains resolve here.
	if (table.ColumnExists(name) && table.GetColumn(name).Generated()) {
		expr = Binder::QualifiedGeneratedExpression(context, table, table.GetColumn(name));
		ExpandStoredGeneratedExpression(expr, table, substitute);
	}
}

void Binder::BindUpdateSet(TableIndex proj_index, std::unique_ptr<LogicalOperator> &root, UpdateSetInfo &set_info,
                           TableCatalogEntry &table, const RelationChecks &target, std::vector<PhysicalIndex> &columns,
                           const std::vector<std::unique_ptr<Expression>> &bound_defaults,
                           std::vector<std::unique_ptr<Expression>> &update_expressions,
                           std::vector<std::unique_ptr<Expression>> &projection_expressions, bool prioritize_table_when_binding) {
	D_ASSERT(set_info.columns.size() == set_info.expressions.size());

	Binder *expr_binder_ptr = this;
	std::shared_ptr<Binder> binder_with_search_path;

	if (prioritize_table_when_binding) {
		binder_with_search_path =
		    CreateBinderWithSearchPath(table.ParentCatalog().GetName(), table.ParentSchema(context).name);
		expr_binder_ptr = binder_with_search_path.get();
	}

	auto &all_columns = table.GetColumns();

	// Bind one column assignment and add it to the UPDATE projection. Shared by
	// the explicit SET list and the stored-generated recompute below so the two
	// paths stay in lockstep.
	auto append_assignment = [&](const ColumnDefinition &column, std::unique_ptr<ParsedExpression> &expr) {
		columns.push_back(column.Physical());
		if (expr->GetExpressionType() == ExpressionType::VALUE_DEFAULT) {
			auto bound_default = bound_defaults[column.StorageOid()]->Copy();
			auto expr_index = ColumnBinding::PushExpression(projection_expressions, std::move(bound_default));
			update_expressions.push_back(
			    std::make_unique<BoundColumnRefExpression>(column.Type(), ColumnBinding(proj_index, expr_index)));
			return;
		}
		UpdateBinder binder(*expr_binder_ptr, context);
		binder.target_type = table.GetExpectedTypeForInsert(column);
		auto bound_expr = binder.Bind(expr);
		if (root) {
			PlanSubqueries(bound_expr, root);
		}
		auto bound_type = bound_expr->GetReturnType();
		auto expr_index = ColumnBinding::PushExpression(projection_expressions, std::move(bound_expr));
		auto source_binding = ColumnBinding(proj_index, expr_index);
		update_expressions.push_back(table.GetDefaultExpressionForColumn(
		    context, bound_type, column.Type(), source_binding, *bound_defaults[column.StorageOid()]));
	};

	// Stored generated columns are recomputed below when an UPDATE assigns a
	// column they derive from; with none present, skip all of that work.
	const bool has_stored_generated = absl::c_any_of(all_columns.Logical(), [](const ColumnDefinition &col) {
		return col.Category() == TableColumnType::GENERATED_STORED;
	});

	// Snapshot the parsed SET expressions before the bind loop consumes them.
	identifier_map_t<std::unique_ptr<ParsedExpression>> parsed_set_exprs;
	if (has_stored_generated) {
		parsed_set_exprs.reserve(set_info.columns.size());
		for (idx_t i = 0; i < set_info.columns.size(); i++) {
			parsed_set_exprs[set_info.columns[i]] = set_info.expressions[i]->Copy();
		}
	}

	const auto assigned = columns.size();
	for (idx_t i = 0; i < set_info.columns.size(); i++) {
		auto &colname = set_info.columns[i];
		auto &expr = set_info.expressions[i];
		if (!table.ColumnExists(colname)) {
			std::vector<std::string> column_names;
			for (auto &col : all_columns.Physical()) {
				column_names.emplace_back(col.Name().GetIdentifierName());
			}
			auto candidates =
			    StringUtil::CandidatesErrorMessage(column_names, colname.GetIdentifierName(), "Did you mean");
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
			                ERR_MSG("Referenced update column ", colname.GetIdentifierName(), " not found in table!\n",
			                        candidates),
			                CURSOR_POS(i < set_info.column_locations.size() ? set_info.column_locations[i]
			                                                                : QueryLocation()));
		}
		auto &column = table.GetColumn(colname);
		if (column.Generated()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_GENERATED_ALWAYS),
			                ERR_MSG("Cant update column ", SQLQuotedIdentifier::ToString(column.Name()),
			                        " because it is a generated column!"));
		}
		if (absl::c_contains(columns, column.Physical())) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("Multiple assignments to same column ", SQLQuotedIdentifier::ToString(colname)));
		}
		append_assignment(column, expr);
	}
	RequireColumns(
	    table, target, AclMode::Update,
	    std::views::transform(std::span<const PhysicalIndex>(columns).subspan(assigned),
	                          [&](PhysicalIndex column) { return all_columns.GetColumn(column).Logical(); }));

	if (!has_stored_generated) {
		return;
	}
	BinderScope definition(*expr_binder_ptr);
	expr_binder_ptr->BindStoredDefinition();
	// Recompute each stored generated column whose value depends on an assigned
	// column. Generated-column references are expanded inline -- the same
	// recursion the binder uses for INSERT defaults and SELECT -- and assigned
	// columns are substituted with their new value, so chained and virtual
	// dependencies resolve without an explicit ordering pass.
	for (auto &column : all_columns.Logical()) {
		if (column.Category() != TableColumnType::GENERATED_STORED) {
			continue;
		}
		auto recompute = Binder::QualifiedGeneratedExpression(context, table, column);
		bool depends_on_update = false;
		ExpandStoredGeneratedExpression(recompute, table, [&](const Identifier &name) -> std::unique_ptr<ParsedExpression> {
			auto entry = parsed_set_exprs.find(name);
			if (entry == parsed_set_exprs.end()) {
				return nullptr;
			}
			// Assigned column: substitute its new value (DEFAULT means the column's default expression, or NULL
			// when it has none). Its own refs read the old row, so it is not expanded further.
			depends_on_update = true;
			if (entry->second->GetExpressionType() != ExpressionType::VALUE_DEFAULT) {
				return entry->second->Copy();
			}
			return Binder::QualifiedDefaultValue(context, table, table.GetColumn(name));
		});
		if (depends_on_update) {
			append_assignment(column, recompute);
		}
	}
}

// This creates a LogicalProjection and moves 'root' into it as a child
// unless there are no expressions to project, in which case it just returns 'root'
std::unique_ptr<LogicalOperator> Binder::BindUpdateSet(LogicalOperator &op, std::unique_ptr<LogicalOperator> root,
                                                  UpdateSetInfo &set_info, TableCatalogEntry &table,
                                                  const RelationChecks &target,
                                                  const std::vector<std::unique_ptr<Expression>> &bound_defaults,
                                                  std::vector<PhysicalIndex> &columns, bool prioritize_table_when_binding) {
	auto proj_index = GenerateTableIndex();

	std::vector<std::unique_ptr<Expression>> projection_expressions;
	BindUpdateSet(proj_index, root, set_info, table, target, columns, bound_defaults, op.expressions,
	              projection_expressions, prioritize_table_when_binding);
	if (op.type != LogicalOperatorType::LOGICAL_UPDATE && projection_expressions.empty()) {
		return root;
	}
	// now create the projection
	auto proj = std::make_unique<LogicalProjection>(proj_index, std::move(projection_expressions));
	proj->AddChild(std::move(root));
	return irs::utils::downCast<LogicalOperator>(std::move(proj));
}

void Binder::BindRowIdColumns(TableCatalogEntry &table, LogicalGet &get, std::vector<std::unique_ptr<Expression>> &expressions) {
	auto row_id_columns = table.GetRowIdColumns();
	auto virtual_columns = table.GetVirtualColumns();
	auto &column_ids = get.GetColumnIds();
	for (auto &row_id_column : row_id_columns) {
		auto row_id_entry = virtual_columns.find(row_id_column);
		if (row_id_entry == virtual_columns.end()) {
			THROW_SQL_ERROR(
			    ERR_CODE(ERRCODE_INTERNAL_ERROR),
			    ERR_MSG("BindRowIdColumns could not find the row id column in the virtual columns list of the table"));
		}
		// check if this column has already been projected
		idx_t column_idx;
		for (column_idx = 0; column_idx < column_ids.size(); ++column_idx) {
			if (column_ids[column_idx].GetPrimaryIndex() == row_id_column) {
				// it has! avoid projecting it again
				break;
			}
		}
		auto row_id_expr = std::make_unique<BoundColumnRefExpression>(
		    row_id_entry->second.type, ColumnBinding(get.table_index, ProjectionIndex(column_idx)));
		row_id_expr->SetAlias(row_id_entry->second.name);
		expressions.push_back(std::move(row_id_expr));
		if (column_idx == column_ids.size()) {
			get.AddColumnId(row_id_column);
		}
	}
}

void Binder::BindOldRowCapture(TableCatalogEntry &table, LogicalGet &get, LogicalProjection &proj,
                               LogicalUpdate &update) {
	// Append a reference to each physical column's scanned pre-update value, in table order, recording the
	// input-chunk index of each so the operator can locate the OLD image without assuming a contiguous layout.
	// rowid is appended afterwards, so it stays the last input column. A column that is SET to a constant is not
	// otherwise scanned, so we add it to the scan here.
	auto &column_ids = get.GetColumnIds();
	for (auto &column : table.GetColumns().Physical()) {
		auto logical_index = column.Logical().index;
		optional_idx get_pos;
		for (idx_t i = 0; i < column_ids.size(); i++) {
			if (column_ids[i].GetPrimaryIndex() == logical_index) {
				get_pos = i;
				break;
			}
		}
		if (!get_pos.IsValid()) {
			get_pos = column_ids.size();
			get.AddColumnId(logical_index);
		}
		update.old_row_columns.push_back(proj.expressions.size());
		proj.expressions.push_back(std::make_unique<BoundColumnRefExpression>(
		    column.Type(), ColumnBinding(get.table_index, ProjectionIndex(get_pos.GetIndex()))));
	}
}

BoundStatement Binder::Bind(UpdateStatement &stmt) {
	return Bind(*stmt.node);
}

BoundStatement Binder::BindNode(UpdateQueryNode &node) {
	std::unique_ptr<LogicalOperator> root;

	// visit the table reference
	auto bound_table = BindTarget(*node.table, TableRefUse::DML_TARGET);
	if (bound_table.plan->type != LogicalOperatorType::LOGICAL_GET) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE), ERR_MSG("Can only update base table"));
	}
	auto &bound_table_get = bound_table.plan->Cast<LogicalGet>();
	auto table_ptr = bound_table_get.GetTable();
	if (!table_ptr) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE), ERR_MSG("Can only update base table"));
	}
	if (bound_table_get.function.verify_dml_target) {
		bound_table_get.function.verify_dml_target(context, bound_table_get.bind_data.get());
	}
	auto resolved = bind_context.GetBinding(bound_table_get.table_index)->GetStandardEntry();
	if (resolved && resolved->type == CatalogType::TABLE_ENTRY) {
		table_ptr = &resolved->Cast<TableCatalogEntry>();
	}
	auto &table = *table_ptr;

	if (!node.prioritize_table_when_binding) {
		if (auto expanded = TryExpandTriggers(node, table, TriggerEventType::UPDATE_EVENT)) {
			return std::move(*expanded);
		}
	}
	const auto target = NewRelationChecks();
	optional_ptr<LogicalGet> get;
	if (node.from_table) {
		auto from_binder = Binder::CreateBinder(context, this);
		BoundJoinRef bound_crossproduct(JoinRefType::CROSS);
		bound_crossproduct.left = std::move(bound_table);
		bound_crossproduct.right = from_binder->Bind(*node.from_table);
		root = CreatePlan(bound_crossproduct);
		get = &root->children[0]->Cast<LogicalGet>();
		bind_context.AddContext(std::move(from_binder->bind_context));
	} else {
		root = std::move(bound_table.plan);
		get = &root->Cast<LogicalGet>();
	}

	if (!table.temporary) {
		// update of persistent table: not read only!
		auto &properties = GetStatementProperties();
		properties.RegisterDBModify(table.GetStorageCatalog(context), context, DatabaseModificationType::UPDATE_DATA);
	}
	auto update = std::make_unique<LogicalUpdate>(table);

	// Trigger expansion flags its generated base UPDATE for OLD capture via scoped binder state (keyed by node
	// identity), so the parsed AST carries no trigger-internal state.
	auto trigger_base = global_binder_state->trigger_bases.find(node);
	bool capture_old_rows = trigger_base != global_binder_state->trigger_bases.end() && !trigger_base->second.empty();

	// set return_chunk boolean early because it needs uses update_is_del_and_insert logic
	if (!node.returning_list.empty() || capture_old_rows) {
		update->return_chunk = true;
	}
	update->capture_old_rows = capture_old_rows;
	// UPDATE ... FROM can match a target row via multiple source rows, so deduplicate keeping the first match;
	// a plain UPDATE cannot produce duplicate row-ids, so it keeps the lock-free path.
	update->row_id_handling = node.from_table ? RowIdHandling::KEEP_FIRST : RowIdHandling::ASSUME_UNIQUE;
	// bind the default values
	BindDefaultValues(table, update->bound_defaults);
	update->bound_constraints = BindConstraints(table);

	// project any additional columns required for the condition/expressions
	if (node.set_info->condition) {
		WhereBinder binder(*this, context);
		auto condition = binder.Bind(node.set_info->condition);

		PlanSubqueries(condition, root);
		auto filter = std::make_unique<LogicalFilter>(std::move(condition));
		filter->AddChild(std::move(root));
		root = std::move(filter);
	}

	D_ASSERT(node.set_info);
	D_ASSERT(node.set_info->columns.size() == node.set_info->expressions.size());

	auto proj_tmp = BindUpdateSet(*update, std::move(root), *node.set_info, table, target, update->bound_defaults,
	                              update->columns, node.prioritize_table_when_binding);
	D_ASSERT(proj_tmp->type == LogicalOperatorType::LOGICAL_PROJECTION);
	auto proj = irs::utils::downCast<LogicalProjection>(std::move(proj_tmp));
	RequireIndexCalls(table, target, update->columns);

	// bind any extra columns necessary for CHECK constraints or indexes;
	// storage-derived decisions (index updates force delete+insert) come
	// from the scan-bound table when the catalog delegates storage
	auto storage_table = get->GetTable();
	if (storage_table && storage_table.get() != &table) {
		storage_table->BindUpdateConstraints(*this, *get, *proj, *update, context);
	} else {
		table.BindUpdateConstraints(*this, *get, *proj, *update, context);
	}

	// capture the pre-update (OLD) row image before rowid so rowid stays the final input column
	if (update->capture_old_rows) {
		BindOldRowCapture(table, *get, *proj, *update);
	}

	// finally bind the row id column and add them to the projection list
	BindRowIdColumns(table, *get, proj->expressions);

	// set the projection as child of the update node and finalize the result
	update->AddChild(std::move(proj));

	auto update_table_index = GenerateTableIndex();
	update->table_index = update_table_index;
	if (!node.returning_list.empty()) {
		bool capture_old = update->capture_old_rows;
		std::unique_ptr<LogicalOperator> update_as_logicaloperator = std::move(update);

		auto returning_result = BindReturning(node, std::move(node.returning_list), table, target, node.table->alias,
		                                      update_table_index, std::move(update_as_logicaloperator));
		if (capture_old) {
			// Expose the captured OLD physical columns as extra output columns of the base CTE, under the reserved
			// names computed once by trigger expansion (threaded via binder state), so the trigger's OLD transition
			// alias can rename them. Public RETURNING (bound above) references only the NEW image, so its semantics
			// are unchanged.
			auto &old_capture_names = global_binder_state->trigger_bases.at(node);
			auto &proj = returning_result.plan->Cast<LogicalProjection>();
			auto new_column_count = table.GetTypes().size();
			idx_t physical_index = 0;
			for (auto &column : table.GetColumns().Physical()) {
				auto &name = old_capture_names[physical_index];
				proj.expressions.push_back(std::make_unique<BoundColumnRefExpression>(
				    name, column.Type(),
				    ColumnBinding(update_table_index, ProjectionIndex(new_column_count + physical_index))));
				returning_result.names.push_back(name);
				returning_result.types.push_back(column.Type());
				physical_index++;
			}
		}
		return returning_result;
	}

	BoundStatement result;
	result.names = {"Count"};
	result.types = {LogicalType::BIGINT};
	result.plan = std::move(update);

	auto &properties = GetStatementProperties();
	properties.result_eagerness = ResultEagerness::FORCED;
	if (!IsInsideSubquery()) {
		properties.return_type = StatementReturnType::CHANGED_ROWS;
	}
	return result;
}

} // namespace duckdb
