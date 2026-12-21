#include "iresearch/planner/binder.hpp"
#include "iresearch/parser/statement/merge_into_statement.hpp"
#include "iresearch/parser/query_node/merge_query_node.hpp"
#include "iresearch/planner/tableref/bound_joinref.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/expression_binder/where_binder.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/planner/operator/logical_merge_into.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression_binder/insert_binder.hpp"
#include "iresearch/parser/tableref/joinref.hpp"
#include "iresearch/parser/expression/default_expression.hpp"
#include "iresearch/parser/tableref/bound_ref_wrapper.hpp"
#include "iresearch/planner/operator/logical_update.hpp"
#include "iresearch/planner/expression_binder/projection_binder.hpp"
#include "iresearch/planner/expression_iterator.hpp"

#include <absl/algorithm/container.h>
#include <algorithm>

namespace duckdb {

std::vector<std::unique_ptr<ParsedExpression>> GenerateColumnReferences(Binder &binder, const std::vector<BindingAlias> &aliases,
                                                              const std::vector<Identifier> &names) {
	std::vector<std::unique_ptr<ParsedExpression>> result;
	D_ASSERT(aliases.size() == names.size());

	for (idx_t c = 0; c < aliases.size(); c++) {
		auto colref = binder.bind_context.CreateColumnReference(aliases[c], names[c],
		                                                        ColumnBindType::DO_NOT_EXPAND_GENERATED_COLUMNS);
		result.push_back(std::move(colref));
	}
	return result;
}

std::unique_ptr<BoundMergeIntoAction>
Binder::BindMergeAction(LogicalMergeInto &merge_into, TableCatalogEntry &table, LogicalGet &get, TableIndex proj_index,
                        std::vector<std::unique_ptr<Expression>> &expressions, MergeIntoAction &action,
                        const std::vector<BindingAlias> &source_aliases, const std::vector<Identifier> &source_names,
                        const RelationChecks &target, bool inserts_checked) {
	auto result = std::make_unique<BoundMergeIntoAction>();
	result->action_type = action.action_type;
	result->on_conflict_update = action.on_conflict_update;
	if (action.condition) {
		ProjectionBinder proj_binder(*this, context, proj_index, expressions, "WHERE clause");
		proj_binder.target_type = LogicalType::BOOLEAN;
		auto cond = proj_binder.Bind(action.condition);
		result->condition = std::move(cond);
	}
	switch (action.action_type) {
	case MergeActionType::MERGE_UPDATE: {
		if (!action.update_info) {
			// empty update list - generate it
			action.update_info = std::make_unique<UpdateSetInfo>();
			if (action.column_order == InsertColumnOrder::INSERT_BY_NAME) {
				for (idx_t i = 0; i < source_names.size(); i++) {
					if (action.exclude_columns.count(source_names[i])) {
						continue;
					}
					action.update_info->columns.push_back(source_names[i]);
					action.update_info->expressions.push_back(bind_context.CreateColumnReference(
					    source_aliases[i], source_names[i], ColumnBindType::DO_NOT_EXPAND_GENERATED_COLUMNS));
				}
			} else {
				// UPDATE BY POSITION - get the name list from the table
				for (auto &col : table.GetColumns().Physical()) {
					action.update_info->columns.push_back(col.Name());
				}
				if (source_names.size() != action.update_info->columns.size()) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
					                ERR_MSG("Data provided for UPDATE did not match column count in table - expected ",
					                        action.update_info->columns.size(), " columns but got ", source_names.size()));
				}
				action.update_info->expressions = GenerateColumnReferences(*this, source_aliases, source_names);
			}
		}
		std::unique_ptr<LogicalOperator> fake_root;
		BindUpdateSet(proj_index, fake_root, *action.update_info, table, target, result->columns,
		              merge_into.bound_defaults, result->expressions, expressions);
		RequireIndexCalls(table, target, result->columns);

		// bind any additional columns that need to be bound for update constraints
		// FIXME: this is pretty hacky
		// construct a dummy projection and update
		LogicalProjection proj(proj_index, std::move(expressions));
		LogicalUpdate update(table);
		update.return_chunk = merge_into.return_chunk;
		update.columns = std::move(result->columns);
		update.expressions = std::move(result->expressions);
		update.bound_defaults = std::move(merge_into.bound_defaults);
		update.bound_constraints = std::move(merge_into.bound_constraints);
		update.update_is_del_and_insert = false;
		update.update_column_count = 0;

		// call BindUpdateConstraints -- storage-derived decisions (an index
		// update forces delete+insert) come from the scan-bound table when the
		// catalog delegates storage, exactly as plan UPDATE does.
		auto storage_table = get.GetTable();
		if (storage_table && storage_table.get() != &table) {
			storage_table->BindUpdateConstraints(*this, get, proj, update, context);
		} else {
			table.BindUpdateConstraints(*this, get, proj, update, context);
		}

		// move all moved values back
		merge_into.bound_defaults = std::move(update.bound_defaults);
		merge_into.bound_constraints = std::move(update.bound_constraints);
		expressions = std::move(proj.expressions);
		result->columns = std::move(update.columns);
		result->expressions = std::move(update.expressions);
		result->update_is_del_and_insert = update.update_is_del_and_insert;
		result->update_column_count = update.update_column_count;
		result->old_value_positions = std::move(update.old_value_positions);
		result->old_value_inputs = std::move(update.old_value_inputs);
		result->in_place_unchanged_rows = update.in_place_unchanged_rows;
		break;
	}
	case MergeActionType::MERGE_INSERT: {
		RequireIndexCalls(table, target, nullptr);
		if (action.column_order == InsertColumnOrder::INSERT_BY_NAME) {
			// INSERT BY NAME - get the name list from the source binder and push it into the table
			if (!action.insert_columns.empty()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("INSERT BY NAME cannot be combined with a column list"));
			}
			action.insert_columns = source_names;
		}
		std::vector<LogicalIndex> named_column_map;
		std::vector<LogicalType> expected_types;
		physical_index_vector_t<idx_t> column_index_map;
		BindInsertColumnList(table, action.insert_columns, action.default_values, named_column_map, expected_types,
		                     column_index_map);

		std::vector<ColumnBinding> insert_bindings;
		std::vector<LogicalType> insert_types;
		const bool listed = !action.expressions.empty();
		if (!action.default_values && !listed) {
			// no expressions: *
			// expand source bindings
			action.expressions = GenerateColumnReferences(*this, source_aliases, source_names);
		}
		CheckInsertColumnCountMismatch(expected_types.size(), action.expressions.size(), !action.insert_columns.empty(),
		                               table.name,
		                               expected_types.size() < action.expressions.size()
		                                   ? action.expressions[expected_types.size()]->GetQueryLocation()
		                                   : QueryLocation());
		if (!inserts_checked) {
			RequireColumns(table, target, AclMode::Insert,
			               std::span<const LogicalIndex>(named_column_map)
			                   .first(MinValue<idx_t>(action.expressions.size(), named_column_map.size())));
		}
		// explicit expressions - plan them
		for (idx_t i = 0; i < action.expressions.size(); i++) {
			auto &column = table.GetColumns().GetColumn(named_column_map[i]);
			if (!inserts_checked && column.Generated() &&
			    action.expressions[i]->GetExpressionType() != ExpressionType::VALUE_DEFAULT) {
				if (listed) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_GENERATED_ALWAYS),
					                ERR_MSG("Cannot insert a non-DEFAULT value into generated column \"",
					                        column.Name().GetIdentifierName(), "\""));
				}
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_GENERATED_ALWAYS),
				                ERR_MSG("Cannot insert into a generated column \"", column.Name().GetIdentifierName(), "\""));
			}

			InsertBinder insert_binder(*this, context);
			insert_binder.target_type = table.GetExpectedTypeForInsert(column);

			TryReplaceDefaultExpression(action.expressions[i], table, column);
			auto insert_expr = insert_binder.Bind(action.expressions[i]);
			auto insert_type = insert_expr->GetReturnType();
			auto expr_index = ColumnBinding::PushExpression(expressions, std::move(insert_expr));
			insert_bindings.emplace_back(proj_index, expr_index);
			insert_types.push_back(std::move(insert_type));
		}

		// Fill the non-generated columns' value expressions, then inline the stored generated ones against them
		// (same single-projection model as INSERT/COPY -- no BoundReferenceExpression in the plan).
		result->expressions.resize(table.GetColumns().PhysicalColumnCount());
		idx_t phys_idx = 0;
		for (auto &col : table.GetColumns().Physical()) {
			if (col.Category() != TableColumnType::GENERATED_STORED) {
				auto storage_idx = col.StorageOid();
				auto mapped_index = column_index_map.empty() ? storage_idx : column_index_map[col.Physical()];
				if (mapped_index == DConstants::INVALID_INDEX) {
					result->expressions[phys_idx] = merge_into.bound_defaults[storage_idx]->Copy();
				} else {
					result->expressions[phys_idx] = table.GetDefaultExpressionForColumn(
					    context, insert_types[mapped_index], col.Type(), insert_bindings[mapped_index],
					    *merge_into.bound_defaults[storage_idx]);
				}
			}
			phys_idx++;
		}
		ComputeStoredGeneratedColumns(table, result->expressions);
		break;
	}
	case MergeActionType::MERGE_ERROR: {
		// bind the error message (if any)
		for (auto &expr : action.expressions) {
			ProjectionBinder proj_binder(*this, context, proj_index, expressions, "Error Message");
			proj_binder.target_type = LogicalType::VARCHAR;
			auto error_msg = proj_binder.Bind(expr);
			result->expressions.push_back(std::move(error_msg));
		}
		break;
	}
	case MergeActionType::MERGE_DELETE:
	case MergeActionType::MERGE_DO_NOTHING:
		// DELETE / DO NOTHING have nothing extra to bind
		break;
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unsupported merge action type"));
	}
	return result;
}

void RewriteMergeBindings(std::unique_ptr<Expression> &expr, const std::vector<ColumnBinding> &source_bindings,
                          TableIndex new_table_index) {
	ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
	    expr, [&](BoundColumnRefExpression &bound_colref, std::unique_ptr<Expression> &expr) {
		    for (idx_t i = 0; i < source_bindings.size(); i++) {
			    if (bound_colref.Binding() == source_bindings[i]) {
				    bound_colref.BindingMutable().table_index = new_table_index;
				    bound_colref.BindingMutable().column_index = ProjectionIndex(i);
			    }
		    }
	    });
}

void RewriteMergeBindings(LogicalOperator &op, const std::vector<ColumnBinding> &source_bindings,
                          TableIndex new_table_index) {
	LogicalOperatorVisitor::EnumerateExpressions(
	    op, [&](std::unique_ptr<Expression> *child) { RewriteMergeBindings(*child, source_bindings, new_table_index); });
}

void CheckMergeAction(MergeActionCondition condition, MergeActionType action_type) {
	if (condition == MergeActionCondition::WHEN_NOT_MATCHED_BY_TARGET) {
		switch (action_type) {
		case MergeActionType::MERGE_UPDATE:
		case MergeActionType::MERGE_DELETE:
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("WHEN NOT MATCHED (BY TARGET) cannot be combined with UPDATE or DELETE actions - as "
			                        "there is no corresponding row in the target to update or delete.\nDid you mean to "
			                        "use WHEN MATCHED or WHEN NOT MATCHED BY SOURCE?"));
		default:
			break;
		}
	}
}

BoundStatement Binder::Bind(MergeIntoStatement &stmt) {
	return Bind(*stmt.node);
}

BoundStatement Binder::BindNode(MergeQueryNode &node, bool inserts_checked) {
	// bind the target table
	auto target_binder = Binder::CreateBinder(context, this);
	auto table_alias = node.target->alias;
	const bool deletes = absl::c_any_of(node.actions, [](const auto &condition) {
		return absl::c_any_of(condition.second, [](const std::unique_ptr<MergeIntoAction> &action) {
			return action->action_type == MergeActionType::MERGE_DELETE;
		});
	});
	auto bound_table =
	    target_binder->BindTarget(*node.target, TableRefUse::DML_TARGET, deletes ? AclMode::Delete : AclMode::NoRights);
	if (bound_table.plan->type != LogicalOperatorType::LOGICAL_GET) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
		                ERR_MSG("Can only merge into base tables!"));
	}
	auto &target_get = bound_table.plan->Cast<LogicalGet>();
	auto table_ptr = target_get.GetTable();
	if (!table_ptr) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE), ERR_MSG("Can only merge into base tables!"));
	}
	if (target_get.function.verify_dml_target) {
		target_get.function.verify_dml_target(context, target_get.bind_data.get());
	}
	auto resolved = target_binder->bind_context.GetBinding(target_get.table_index)->GetStandardEntry();
	if (resolved && resolved->type == CatalogType::TABLE_ENTRY) {
		table_ptr = &resolved->Cast<TableCatalogEntry>();
	}
	auto &table = *table_ptr;
	const auto target = NewRelationChecks();

	bool has_triggers = false;
	auto transaction = table.ParentCatalog().GetCatalogTransaction(context);
	table.ScanTriggers(transaction, [&](CatalogEntry &) { has_triggers = true; });
	if (has_triggers && !global_binder_state->trigger_expanded_tables.count(table)) {
		// if the table is not in the trigger_expanded tables, it means that we're on a top level MERGE INTO
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("MERGE INTO is not supported on tables with triggers"));
	}

	if (!table.temporary) {
		// update of persistent table: not read only!
		auto &properties = GetStatementProperties();
		// modification type depends on actions
		DatabaseModificationType modification;
		for (auto &action_condition : node.actions) {
			for (auto &action : action_condition.second) {
				switch (action->action_type) {
				case MergeActionType::MERGE_UPDATE:
					modification |= DatabaseModificationType::UPDATE_DATA;
					break;
				case MergeActionType::MERGE_DELETE:
					modification |= DatabaseModificationType::DELETE_DATA;
					break;
				case MergeActionType::MERGE_INSERT:
					modification |= DatabaseModificationType::INSERT_DATA;
					break;
				default:
					break;
				}
			}
		}
		properties.RegisterDBModify(table.GetStorageCatalog(context), context, modification);
	}

	// bind the source
	auto source_binder = Binder::CreateBinder(context, this);
	auto source_binding = source_binder->Bind(*node.source);

	// get the source names/types and collect source table indices for validation
	std::vector<BindingAlias> source_aliases;
	std::vector<Identifier> source_names;
	for (auto &binding_entry : source_binder->bind_context.GetBindingsList()) {
		auto &binding = *binding_entry;
		auto &column_names = binding.GetColumnNames();
		for (idx_t c = 0; c < column_names.size(); c++) {
			source_aliases.push_back(binding.GetBindingAlias());
			source_names.push_back(column_names[c]);
		}
	}
	// bind the WHEN NOT MATCHED BY SOURCE / TARGET merge actions
	auto &get = bound_table.plan->Cast<LogicalGet>();
	auto merge_into = std::make_unique<LogicalMergeInto>(table);
	merge_into->return_chunk = !node.returning_list.empty();
	merge_into->table_index = GenerateTableIndex();
	auto proj_index = GenerateTableIndex();
	std::vector<std::unique_ptr<Expression>> projection_expressions;

	// bind table constraints/default values in case these are referenced
	BindDefaultValues(table, merge_into->bound_defaults);

	merge_into->bound_constraints = BindConstraints(table);

	// must be set before ANY action is bound: update actions bound with return_chunk
	// project every table column (PhysicalUpdate builds the full RETURNING row from them)
	if (!node.returning_list.empty()) {
		merge_into->return_chunk = true;
	}

	for (auto &entry : node.actions) {
		if (entry.first == MergeActionCondition::WHEN_MATCHED) {
			continue;
		}
		auto &action_binder =
		    entry.first == MergeActionCondition::WHEN_NOT_MATCHED_BY_TARGET ? *source_binder : *target_binder;
		std::vector<std::unique_ptr<BoundMergeIntoAction>> bound_actions;
		for (auto &action : entry.second) {
			CheckMergeAction(entry.first, action->action_type);
			bound_actions.push_back(action_binder.BindMergeAction(*merge_into, table, get, proj_index,
			                                                      projection_expressions, *action, source_aliases,
			                                                      source_names, target, inserts_checked));
		}
		merge_into->actions.emplace(entry.first, std::move(bound_actions));
	}

	// bind the join between the source and target
	// our conditions determine the join type we need
	// if we have WHEN NOT MATCHED BY SOURCE we need all source rows -> RIGHT join
	// if we have WHEN NOT MATCHED BY TARGET we need all target rows -> LEFT join
	// if we have both                                               -> FULL join
	// if we only have WHEN MATCHED we only need matches             -> INNER join
	JoinRef join;
	auto has_not_matched_by_source = node.actions.count(MergeActionCondition::WHEN_NOT_MATCHED_BY_SOURCE) > 0;
	auto has_not_matched_by_target = node.actions.count(MergeActionCondition::WHEN_NOT_MATCHED_BY_TARGET) > 0;
	if (has_not_matched_by_source && has_not_matched_by_target) {
		join.type = JoinType::OUTER;
	} else if (has_not_matched_by_source) {
		join.type = JoinType::RIGHT;
	} else if (has_not_matched_by_target) {
		join.type = JoinType::LEFT;
	} else {
		join.type = JoinType::INNER;
	}
	join.left = std::make_unique<BoundRefWrapper>(std::move(source_binding), std::move(source_binder));
	join.right = std::make_unique<BoundRefWrapper>(std::move(bound_table), std::move(target_binder));
	if (node.join_condition) {
		join.condition = std::move(node.join_condition);
	} else {
		join.using_columns = std::move(node.using_columns);
	}
	auto bound_join_node = Bind(join);

	auto root = std::move(bound_join_node.plan);
	auto join_ref = std::reference_wrapper<LogicalOperator>(*root);
	while (join_ref.get().children.size() == 1) {
		join_ref = *join_ref.get().children[0];
	}
	if (join_ref.get().children.size() != 2) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Expected a join after binding a join operator - but got a ",
		                        magic_enum::enum_name(join_ref.get().type)));
	}
	// kind of hacky, CreatePlan turns a RIGHT join into a LEFT join so the children get reversed from what we need
	bool inverted = join.type == JoinType::RIGHT;
	auto &source = join_ref.get().children[inverted ? 1 : 0];

	// bind WHEN_MATCHED merge actions (can contain references to both source and target)
	for (auto &entry : node.actions) {
		if (entry.first != MergeActionCondition::WHEN_MATCHED) {
			continue;
		}
		std::vector<std::unique_ptr<BoundMergeIntoAction>> bound_actions;
		for (auto &action : entry.second) {
			CheckMergeAction(entry.first, action->action_type);
			bound_actions.push_back(BindMergeAction(*merge_into, table, get, proj_index, projection_expressions,
			                                        *action, source_aliases, source_names, target, inserts_checked));
		}
		merge_into->actions.emplace(entry.first, std::move(bound_actions));
	}

	// plan merge action subqueries
	for (auto &expr : projection_expressions) {
		PlanSubqueries(expr, root);
	}

	if (has_not_matched_by_source) {
		// if we have "has_not_matched_by_source" we need to push an extra marker into the source
		// this marker tells us if we have found a source match or not
		auto new_proj_index = GenerateTableIndex();
		auto source_bindings = source->GetColumnBindings();
		auto proj = LogicalProjection::CreateIdentity(new_proj_index, std::move(source));

		// insert the source marker
		auto marker = std::make_unique<BoundConstantExpression>(Value::INTEGER(42));
		marker->SetAlias("source_marker");
		ColumnBinding source_marker;
		auto source_marker_idx = ColumnBinding::PushExpression(proj->expressions, std::move(marker));
		source_marker = ColumnBinding(new_proj_index, source_marker_idx);
		source = std::move(proj);

		// rewrite "column_bindings" in the join to refer to the new projection we have just pushed
		for (auto &expr : projection_expressions) {
			RewriteMergeBindings(expr, source_bindings, new_proj_index);
		}
		RewriteMergeBindings(*root, source_bindings, new_proj_index);
		RewriteMergeBindings(join_ref, source_bindings, new_proj_index);
		RewriteMergeBindings(*merge_into, source_bindings, new_proj_index);

		// push a reference
		merge_into->source_marker = projection_expressions.size();
		auto marker_ref = std::make_unique<BoundColumnRefExpression>(LogicalType::INTEGER, source_marker);
		marker_ref->SetAlias("source_marker");
		projection_expressions.push_back(std::move(marker_ref));
	}

	// Check if we have a DELETE action
	bool has_delete_action = false;
	for (auto &entry : merge_into->actions) {
		for (auto &action : entry.second) {
			if (action->action_type == MergeActionType::MERGE_DELETE) {
				has_delete_action = true;
				break;
			}
		}
		if (has_delete_action) {
			break;
		}
	}

	// If RETURNING is present and we have a DELETE action, add all physical columns to the scan
	// so the delete passes them through. Generated columns will be computed in the RETURNING projection by the binder.
	if (has_delete_action && !node.returning_list.empty()) {
		auto &target_binding = join_ref.get().children[inverted ? 0 : 1];
		BindDeleteReturningColumns(table, get, merge_into->delete_return_columns, projection_expressions,
		                           *target_binding);
	}

	merge_into->row_id_start = projection_expressions.size();
	// Row ID columns must remain last: PhysicalMergeInto treats the trailing columns as one composite key.
	BindRowIdColumns(table, get, projection_expressions);

	auto proj = std::make_unique<LogicalProjection>(proj_index, std::move(projection_expressions));
	proj->AddChild(std::move(root));

	merge_into->AddChild(std::move(proj));

	if (!node.returning_list.empty()) {
		auto merge_table_index = merge_into->table_index;
		std::unique_ptr<LogicalOperator> index_as_logicaloperator = std::move(merge_into);

		// add the merge_action virtual column
		virtual_column_map_t virtual_columns;
		virtual_columns.insert(std::make_pair(VIRTUAL_COLUMN_START, TableColumn("merge_action", LogicalType::VARCHAR)));
		return BindReturning(node, std::move(node.returning_list), table, target, table_alias, merge_table_index,
		                     std::move(index_as_logicaloperator), std::move(virtual_columns));
	}

	BoundStatement result;
	result.plan = std::move(merge_into);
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
