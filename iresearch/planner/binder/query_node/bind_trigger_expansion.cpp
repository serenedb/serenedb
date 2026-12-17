#include "iresearch/planner/binder.hpp"

#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/trigger_catalog_entry.hpp"
#include "iresearch/common/enums/cte_materialize.hpp"
#include "iresearch/common/enums/trigger_type.hpp"
#include "iresearch/common/stack_depth.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/uuid.hpp"
#include "iresearch/parser/common_table_expression_info.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/parser/query_node/delete_query_node.hpp"
#include "iresearch/parser/query_node/insert_query_node.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/query_node/update_query_node.hpp"
#include "iresearch/parser/statement/insert_statement.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/common/column_index.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/expression_binder/returning_binder.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/operator/logical_cteref.hpp"
#include "iresearch/planner/operator/logical_delete.hpp"
#include "iresearch/planner/operator/logical_insert.hpp"
#include "iresearch/planner/operator/logical_materialized_cte.hpp"
#include "iresearch/planner/operator/logical_trigger.hpp"
#include "iresearch/planner/operator/logical_update.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <algorithm>
#include <unordered_set>

namespace duckdb {

// Defined in binder.cpp — rejects 'excluded'-qualified columns in RETURNING, matching the no-trigger path.
void VerifyNotExcluded(const ParsedExpression &root_expr);

std::vector<std::reference_wrapper<const TriggerCatalogEntry>> Binder::FiringTriggers(TableCatalogEntry &table, TriggerTiming timing,
                                                                    TriggerEventType event_type,
                                                                    TriggerForEach for_each) {
	auto triggers =
	    table.GetTriggersForEvent(table.ParentCatalog().GetCatalogTransaction(context), timing, event_type, for_each);
	const auto role = GetReplicationRole(context);
	std::vector<std::reference_wrapper<const TriggerCatalogEntry>> result;
	for (auto &trigger : triggers) {
		if (trigger.get().Fires(role)) {
			result.push_back(trigger);
		}
	}
	return result;
}

std::unique_ptr<BoundStatement> Binder::TryExpandTriggers(QueryNode &node, TableCatalogEntry &table,
                                                     TriggerEventType event_type) {
	D_ASSERT(node.type == QueryNodeType::INSERT_QUERY_NODE || node.type == QueryNodeType::UPDATE_QUERY_NODE ||
	         node.type == QueryNodeType::DELETE_QUERY_NODE);
	auto &expanded_tables = global_binder_state->trigger_expanded_tables;
	if (expanded_tables.find(table) != expanded_tables.end()) {
		if (global_binder_state->trigger_creation_table == &table) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Recursive trigger chains are not yet supported (trigger cycle detected through "
			                        "trigger ",
			                        SQLQuotedIdentifier::ToString(global_binder_state->trigger_creation_name),
			                        " on table ", SQLQuotedIdentifier::ToString(table.name), ")"));
		}
		return nullptr;
	}
	// FOR EACH ROW triggers are expanded separately via TryExpandRowTriggers; this path only fires statement triggers.
	auto before_triggers = FiringTriggers(table, TriggerTiming::BEFORE, event_type, TriggerForEach::STATEMENT);
	auto after_triggers = FiringTriggers(table, TriggerTiming::AFTER, event_type, TriggerForEach::STATEMENT);

	// UPDATE OF <cols>: drop triggers whose OF list is disjoint from the SET list.
	// Triggers without an OF list are unrestricted and always fire.
	if (event_type == TriggerEventType::UPDATE_EVENT && node.type == QueryNodeType::UPDATE_QUERY_NODE) {
		auto &update_node = node.Cast<UpdateQueryNode>();
		identifier_set_t updated_columns;
		if (update_node.set_info) {
			updated_columns.insert(update_node.set_info->columns.begin(), update_node.set_info->columns.end());
		}
		auto trigger_does_not_fire = [&](std::reference_wrapper<const TriggerCatalogEntry> trig) {
			const auto &of_cols = trig.get().columns;
			return !of_cols.empty() &&
			       absl::c_none_of(of_cols, [&](const Identifier &c) { return updated_columns.count(c) > 0; });
		};
		auto drop_non_firing = [&](std::vector<std::reference_wrapper<const TriggerCatalogEntry>> &triggers) {
			std::erase_if(triggers, trigger_does_not_fire);
		};
		drop_non_firing(before_triggers);
		drop_non_firing(after_triggers);
	}

	if (before_triggers.empty() && after_triggers.empty()) {
		return nullptr;
	}
	if (node.type == QueryNodeType::INSERT_QUERY_NODE) {
		auto &insert_node = node.Cast<InsertQueryNode>();
		if (insert_node.on_conflict_info && insert_node.on_conflict_info->action_type != OnConflictAction::NOTHING) {
			// Only AFTER triggers can carry REFERENCING NEW TABLE — BEFORE rejects it at CREATE time.
			for (auto &trigger : after_triggers) {
				if (!trigger.get().referencing_new_table.empty()) {
					THROW_SQL_ERROR(
					    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
					    ERR_MSG("ON CONFLICT DO UPDATE is not yet supported with REFERENCING NEW TABLE AS triggers"));
				}
			}
		}
	}
	expanded_tables.insert(table);
	auto bound = ExpandTriggers(node, table, before_triggers, after_triggers);

	// Only track this table as expanded for the duration of its own subtree in the trigger chain.
	expanded_tables.erase(table);
	return std::make_unique<BoundStatement>(std::move(bound));
}

static constexpr const char *TRIGGER_BASE_CTE_PREFIX = "__duckdb_trigger_base_";
static constexpr const char *TRIGGER_BODY_CTE_PREFIX = "__duckdb_trigger_body_";
static constexpr const char *TRIGGER_BEFORE_BODY_CTE_PREFIX = "__duckdb_trigger_before_body_";

static std::unique_ptr<CommonTableExpressionInfo> MakeTransitionTableAliasCTE(const Identifier &base_cte_name,
                                                                         const identifier_set_t &exclude_columns) {
	auto alias_cte = std::make_unique<CommonTableExpressionInfo>();
	auto alias_select = std::make_unique<SelectNode>();
	auto star = std::make_unique<StarExpression>();
	// Hide injected virtual columns from trigger bodies that SELECT * over the transition table.
	for (auto &name : exclude_columns) {
		star->ExcludeListMutable().insert(QualifiedColumnName(name));
	}
	alias_select->select_list.push_back(std::move(star));
	auto alias_ref = std::make_unique<BaseTableRef>();
	alias_ref->SetTable(base_cte_name);
	alias_select->from_table = std::move(alias_ref);
	alias_cte->query_node = std::move(alias_select);
	alias_cte->materialized = CTEMaterialize::CTE_MATERIALIZE_DEFAULT;
	return alias_cte;
}

// Reserved names under which the base UPDATE CTE exposes the captured OLD physical columns, one per physical
// column in table order. Computed once per expansion and threaded to every consumer (the base UPDATE binding,
// the OLD transition alias, and the NEW-alias exclude set), so no layer re-derives the contract independently.
// The prefix is extended until it is not a case-insensitive prefix of any real column name, so the reserved
// names cannot collide with a user column (which would otherwise make the OLD alias silently read the NEW value).
static std::vector<Identifier> OldCaptureColumnNames(const TableCatalogEntry &table) {
	std::string prefix = "__duckdb_old_col_";
	bool collides = true;
	while (collides) {
		collides = false;
		for (auto &column : table.GetColumns().Logical()) {
			auto &name = column.Name();
			if (absl::StartsWithIgnoreCase(name.GetIdentifierName(), prefix)) {
				prefix += "_";
				collides = true;
				break;
			}
		}
	}
	std::vector<Identifier> names;
	idx_t physical_index = 0;
	for (auto &column : table.GetColumns().Physical()) {
		(void)column;
		names.push_back(Identifier(absl::StrCat(prefix, physical_index)));
		physical_index++;
	}
	return names;
}

// Recursively replace references to generated columns with a copy of their generated expression, so the result
// references only physical columns. This makes the recomputation independent of generated-column declaration
// order (a generated column may reference another generated column declared later).
static void InlineGeneratedColumnRefs(ClientContext &context, std::unique_ptr<ParsedExpression> &expr,
                                      const TableCatalogEntry &table) {
	if (expr->GetExpressionType() == ExpressionType::COLUMN_REF) {
		auto &colref = expr->Cast<ColumnRefExpression>();
		if (!colref.IsQualified() && table.GetColumns().ColumnExists(colref.GetColumnName())) {
			auto &column = table.GetColumns().GetColumn(colref.GetColumnName());
			if (column.Generated()) {
				expr = Binder::QualifiedGeneratedExpression(context, table, column);
				InlineGeneratedColumnRefs(context, expr, table);
				return;
			}
		}
	}
	ParsedExpressionIterator::EnumerateChildren(
	    *expr, [&](std::unique_ptr<ParsedExpression> &child) { InlineGeneratedColumnRefs(context, child, table); });
}

// OLD transition alias for UPDATE: the base CTE exposes the pre-update physical columns under internal names.
// Rename them back to the real column names and (re)compute generated columns over those OLD values. The result
// exposes exactly the logical table columns, in table order — no rowid, physical-only, or capture columns.
static std::unique_ptr<CommonTableExpressionInfo> MakeUpdateOldAliasCTE(ClientContext &context,
                                                                   const TableCatalogEntry &table,
                                                                   const Identifier &base_cte_name,
                                                                   const std::vector<Identifier> &old_capture_names) {
	// Inner select: rename each captured OLD physical column (exposed under its reserved name) to its real name.
	auto inner = std::make_unique<SelectNode>();
	idx_t physical_index = 0;
	for (auto &column : table.GetColumns().Physical()) {
		auto colref = std::make_unique<ColumnRefExpression>(old_capture_names[physical_index]);
		colref->SetAlias(column.Name());
		inner->select_list.push_back(std::move(colref));
		physical_index++;
	}
	auto inner_from = std::make_unique<BaseTableRef>();
	inner_from->SetTable(base_cte_name);
	inner->from_table = std::move(inner_from);

	auto alias_cte = std::make_unique<CommonTableExpressionInfo>();
	alias_cte->materialized = CTEMaterialize::CTE_MATERIALIZE_DEFAULT;

	if (!table.HasGeneratedColumns()) {
		// The renamed physical columns already are the full logical row, in table order.
		alias_cte->query_node = std::move(inner);
		return alias_cte;
	}

	// Wrap the renamed OLD image so generated columns can be recomputed over it, producing every logical column.
	auto inner_stmt = std::make_unique<SelectStatement>();
	inner_stmt->node = std::move(inner);
	auto subquery = std::make_unique<SubqueryRef>(std::move(inner_stmt));

	auto outer = std::make_unique<SelectNode>();
	for (auto &column : table.GetColumns().Logical()) {
		if (column.Generated()) {
			auto expr = Binder::QualifiedGeneratedExpression(context, table, column);
			InlineGeneratedColumnRefs(context, expr, table);
			expr->SetAlias(column.Name());
			outer->select_list.push_back(std::move(expr));
		} else {
			outer->select_list.push_back(std::make_unique<ColumnRefExpression>(column.Name()));
		}
	}
	outer->from_table = std::move(subquery);
	alias_cte->query_node = std::move(outer);
	return alias_cte;
}

static std::vector<std::unique_ptr<ParsedExpression>> &GetDMLReturningList(QueryNode &node) {
	switch (node.type) {
	case QueryNodeType::INSERT_QUERY_NODE:
		return node.Cast<InsertQueryNode>().returning_list;
	case QueryNodeType::UPDATE_QUERY_NODE:
		return node.Cast<UpdateQueryNode>().returning_list;
	case QueryNodeType::DELETE_QUERY_NODE:
		return node.Cast<DeleteQueryNode>().returning_list;
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("GetDMLReturningList: unexpected node type"));
	}
}

static Identifier GetTableAlias(const QueryNode &node, const Identifier &fallback) {
	switch (node.type) {
	case QueryNodeType::INSERT_QUERY_NODE: {
		auto &n = node.Cast<InsertQueryNode>();
		if (n.table_ref && !n.table_ref->alias.empty()) {
			return n.table_ref->alias;
		}
		return fallback;
	}
	case QueryNodeType::UPDATE_QUERY_NODE: {
		auto &n = node.Cast<UpdateQueryNode>();
		if (n.table && !n.table->alias.empty()) {
			return n.table->alias;
		}
		return fallback;
	}
	case QueryNodeType::DELETE_QUERY_NODE: {
		auto &n = node.Cast<DeleteQueryNode>();
		if (n.table && !n.table->alias.empty()) {
			return n.table->alias;
		}
		return fallback;
	}
	default:
		D_ASSERT(false);
		return fallback;
	}
}

// Raw table_ref alias (empty if none) — an empty alias lets the binding derive
// catalog.schema.table from the entry, so qualified RETURNING columns resolve.
static Identifier GetReturningAlias(const QueryNode &node) {
	switch (node.type) {
	case QueryNodeType::INSERT_QUERY_NODE:
		return node.Cast<InsertQueryNode>().table_ref ? node.Cast<InsertQueryNode>().table_ref->alias : Identifier();
	case QueryNodeType::UPDATE_QUERY_NODE:
		return node.Cast<UpdateQueryNode>().table ? node.Cast<UpdateQueryNode>().table->alias : Identifier();
	case QueryNodeType::DELETE_QUERY_NODE:
		return node.Cast<DeleteQueryNode>().table ? node.Cast<DeleteQueryNode>().table->alias : Identifier();
	default:
		return Identifier();
	}
}

// Virtual columns exposed to RETURNING — only DELETE, mirroring the no-trigger path.
static virtual_column_map_t ReturningVirtualColumns(const QueryNode &node, const TableCatalogEntry &table) {
	if (node.type == QueryNodeType::DELETE_QUERY_NODE) {
		return table.GetVirtualColumns();
	}
	return virtual_column_map_t();
}

// Virtual columns the RETURNING list references, so the base CTE can materialise them (RETURNING *
// does not include rowid).  Matched on the trailing identifier — the only table in scope is the
// target.  Returns (id, name) pairs, deduplicated.
static std::vector<std::pair<column_t, Identifier>> ReferencedVirtualColumns(std::vector<std::unique_ptr<ParsedExpression>> &returning_list,
                                                                   const virtual_column_map_t &virtual_cols,
                                                                   const TableCatalogEntry &table) {
	std::vector<std::pair<column_t, Identifier>> result;
	if (virtual_cols.empty()) {
		return result;
	}
	// A virtual column shadowed by a real column of the same name is not virtual here: RETURNING *
	// already materialises the real column, and injecting would duplicate the name.
	identifier_set_t real_names;
	for (auto &col : table.GetColumns().Logical()) {
		real_names.insert(col.Name());
	}
	irs::containers::NodeHashSet<column_t> seen;
	for (auto &expr : returning_list) {
		ParsedExpressionIterator::VisitExpression<ColumnRefExpression>(*expr, [&](const ColumnRefExpression &cr) {
			auto &cn = cr.ColumnNames();
			if (cn.empty()) {
				return;
			}
			for (auto &vc : virtual_cols) {
				if (real_names.find(vc.second.name) != real_names.end()) {
					continue;
				}
				if (cn.back() == vc.second.name && seen.insert(vc.first).second) {
					result.emplace_back(vc.first, vc.second.name);
				}
			}
		});
	}
	return result;
}

static void AddAfterTriggerCTEs(ClientContext &context, SelectNode &outer,
                                const std::vector<std::reference_wrapper<const TriggerCatalogEntry>> &after_triggers,
                                const Identifier &base_cte_name, const std::string &uuid_suffix,
                                const identifier_set_t &injected_names, const TableCatalogEntry &table,
                                const std::vector<Identifier> &old_capture_names) {
	// For UPDATE with OLD capture the base CTE also carries the reserved OLD columns; keep them out of the NEW alias.
	bool update_old_capture = !old_capture_names.empty();
	identifier_set_t new_alias_exclude = injected_names;
	new_alias_exclude.insert(old_capture_names.begin(), old_capture_names.end());

	for (idx_t i = 0; i < after_triggers.size(); i++) {
		auto &trigger = after_triggers[i].get();
		Identifier body_cte_name(absl::StrCat(TRIGGER_BODY_CTE_PREFIX, i + 1, "_", uuid_suffix));

		auto trig_cte = std::make_unique<CommonTableExpressionInfo>();
		trig_cte->query_node = trigger.trigger_action->Copy();
		trig_cte->materialized = CTEMaterialize::CTE_MATERIALIZE_DEFAULT;
		trig_cte->is_trigger_generated = true;
		trig_cte->trigger = &trigger;

		// Scoped to this body so sibling triggers can't see the alias.
		auto &body_map = trig_cte->query_node->cte_map.map;
		if (!trigger.referencing_new_table.empty() && body_map.find(trigger.referencing_new_table) == body_map.end()) {
			body_map[trigger.referencing_new_table] = MakeTransitionTableAliasCTE(base_cte_name, new_alias_exclude);
		}
		if (!trigger.referencing_old_table.empty() && body_map.find(trigger.referencing_old_table) == body_map.end()) {
			// UPDATE captures OLD as reserved columns that must be renamed; INSERT/DELETE expose it as-is.
			body_map[trigger.referencing_old_table] =
			    update_old_capture ? MakeUpdateOldAliasCTE(context, table, base_cte_name, old_capture_names)
			                       : MakeTransitionTableAliasCTE(base_cte_name, injected_names);
		}

		outer.cte_map.map[body_cte_name] = std::move(trig_cte);
	}
}

// Build the trigger CTE chain as a SelectNode: BEFORE bodies → base DML → AFTER bodies.
// For RETURNING the outer projection is a plain SELECT *, rebound through ReturningBinder later.
static std::unique_ptr<SelectNode> BuildTriggerChain(ClientContext &context, const QueryNode &node,
                                                const TableCatalogEntry &table,
                                                const std::vector<std::reference_wrapper<const TriggerCatalogEntry>> &before_triggers,
                                                const std::vector<std::reference_wrapper<const TriggerCatalogEntry>> &after_triggers,
                                                const std::string &uuid_suffix, const Identifier &base_cte_name,
                                                bool has_returning,
                                                const std::vector<std::pair<column_t, Identifier>> &injected_virtuals,
                                                const std::vector<Identifier> &old_capture_names) {
	auto outer = std::make_unique<SelectNode>();
	if (has_returning) {
		outer->select_list.push_back(std::make_unique<StarExpression>());
	} else {
		outer->select_list.push_back(
		    std::make_unique<FunctionExpression>("count_star", std::vector<std::unique_ptr<ParsedExpression>>()));
	}
	auto from_ref = std::make_unique<BaseTableRef>();
	from_ref->SetTable(base_cte_name);
	from_ref->alias = GetTableAlias(node, table.name);
	outer->from_table = std::move(from_ref);

	// BEFORE bodies (no transition tables — REFERENCING is rejected at CREATE time).
	for (idx_t i = 0; i < before_triggers.size(); i++) {
		Identifier body_cte_name(absl::StrCat(TRIGGER_BEFORE_BODY_CTE_PREFIX, i + 1, "_", uuid_suffix));
		auto &trigger = before_triggers[i].get();
		auto trig_cte = std::make_unique<CommonTableExpressionInfo>();
		trig_cte->query_node = trigger.trigger_action->Copy();
		trig_cte->materialized = CTEMaterialize::CTE_MATERIALIZE_DEFAULT;
		trig_cte->is_trigger_generated = true;
		trig_cte->trigger = &trigger;
		outer->cte_map.map[body_cte_name] = std::move(trig_cte);
	}

	// Base CTE: the DML with RETURNING * (full rows for transition tables), plus referenced
	// virtual columns appended so they are materialised for the RETURNING projection.
	auto base_node = node.Copy();
	auto &base_returning = GetDMLReturningList(*base_node);
	base_returning.push_back(std::make_unique<StarExpression>());
	identifier_set_t injected_names;
	for (auto &vc : injected_virtuals) {
		base_returning.push_back(std::make_unique<ColumnRefExpression>(vc.second));
		injected_names.insert(vc.second);
	}
	auto base_cte = std::make_unique<CommonTableExpressionInfo>();
	base_cte->query_node = std::move(base_node);
	base_cte->materialized = CTEMaterialize::CTE_MATERIALIZE_ALWAYS;
	base_cte->is_trigger_generated = true;
	outer->cte_map.map[base_cte_name] = std::move(base_cte);

	AddAfterTriggerCTEs(context, *outer, after_triggers, base_cte_name, uuid_suffix, injected_names, table,
	                    old_capture_names);
	return outer;
}

BoundStatement Binder::BindTriggerChain(QueryNode &chain, QueryNode &base, std::vector<Identifier> old_capture_names) {
	auto &trigger_bases = global_binder_state->trigger_bases;
	trigger_bases.emplace(base, std::move(old_capture_names));
	auto result = Bind(chain);
	trigger_bases.erase(base);
	return result;
}

BoundStatement Binder::ExpandTriggers(QueryNode &node, TableCatalogEntry &table,
                                      const std::vector<std::reference_wrapper<const TriggerCatalogEntry>> &before_triggers,
                                      const std::vector<std::reference_wrapper<const TriggerCatalogEntry>> &after_triggers) {
	D_ASSERT(!before_triggers.empty() || !after_triggers.empty());
	D_ASSERT(node.type == QueryNodeType::INSERT_QUERY_NODE || node.type == QueryNodeType::UPDATE_QUERY_NODE ||
	         node.type == QueryNodeType::DELETE_QUERY_NODE);

	// Drain before copying so the base CTE copy's returning_list starts empty.
	auto user_returning_list = std::move(GetDMLReturningList(node));
	bool has_returning = !user_returning_list.empty();

	auto virtual_columns = ReturningVirtualColumns(node, table);
	auto injected_virtuals = has_returning ? ReferencedVirtualColumns(user_returning_list, virtual_columns, table)
	                                       : std::vector<std::pair<column_t, Identifier>>();

	auto uuid_suffix = UUID::ToString(UUID::GenerateRandomUUID());
	Identifier base_cte_name(TRIGGER_BASE_CTE_PREFIX + uuid_suffix);

	// Capture the pre-update (OLD) image when this is an UPDATE and at least one AFTER trigger references OLD.
	// The reserved OLD-capture column names are computed once here and threaded to every consumer.
	std::vector<Identifier> old_capture_names;
	if (node.type == QueryNodeType::UPDATE_QUERY_NODE &&
	    absl::c_any_of(after_triggers,
	                   [](std::reference_wrapper<const TriggerCatalogEntry> t) { return !t.get().referencing_old_table.empty(); })) {
		old_capture_names = OldCaptureColumnNames(table);
	}

	auto outer = BuildTriggerChain(context, node, table, before_triggers, after_triggers, uuid_suffix, base_cte_name,
	                               has_returning, injected_virtuals, old_capture_names);
	auto chain = BindTriggerChain(*outer, *outer->cte_map.map[base_cte_name]->query_node, std::move(old_capture_names));

	if (!has_returning) {
		auto &properties = GetStatementProperties();
		properties.result_eagerness = ResultEagerness::FORCED;
		properties.return_type = StatementReturnType::CHANGED_ROWS;
		return chain;
	}

	// SELECT * over the base CTE yields a projection with contiguous bindings (index, 0..n-1), so we
	// bind the RETURNING list against that index directly as an identity base-table binding.
	auto child_bindings = chain.plan->GetColumnBindings();
	D_ASSERT(!child_bindings.empty() && child_bindings.size() == chain.types.size());
	auto base_index = child_bindings[0].table_index;

	// Bind RETURNING with ReturningBinder over a base-table binding of the real table — same rules as
	// the no-trigger path (rejects aggregates/subqueries/windows, resolves qualified columns, virtual
	// vs real rowid).  bound_columns is the identity over all logical columns (generated included)
	// because our RETURNING * child materialises every logical column in order.
	auto returning_binder_owner = Binder::CreateBinder(context);
	std::vector<Identifier> col_names;
	std::vector<LogicalType> col_types;
	std::vector<ColumnIndex> bound_columns;
	idx_t logical_count = 0;
	for (auto &col : table.GetColumns().Logical()) {
		col_names.push_back(col.Name());
		col_types.push_back(col.Type());
		bound_columns.emplace_back(logical_count);
		logical_count++;
	}
	returning_binder_owner->acting = acting;
	returning_binder_owner->bind_context
	    .AddBaseTable(base_index, GetReturningAlias(node), col_names, col_types, bound_columns, table,
	                  std::move(virtual_columns))
	    .checks = ReadChecks(table, NewRelationChecks());
	ReturningBinder returning_binder(*returning_binder_owner, context);

	std::vector<std::unique_ptr<ParsedExpression>> expanded_returning;
	returning_binder_owner->ExpandStarExpressions(user_returning_list, expanded_returning);
	if (expanded_returning.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("RETURNING list is empty!"));
	}
	BoundStatement result;
	std::vector<std::unique_ptr<Expression>> proj_exprs;
	for (auto &returning_expr : expanded_returning) {
		VerifyNotExcluded(*returning_expr);
		LogicalType result_type;
		auto bound_expr = returning_binder.Bind(returning_expr, &result_type);
		result.names.push_back(bound_expr->GetName());
		result.types.push_back(result_type);
		proj_exprs.push_back(std::move(bound_expr));
	}

	// Virtual columns bind to a sentinel id, but the chain materialised them as trailing columns at
	// logical_count + k.  Remap those bindings to their real positions.
	if (!injected_virtuals.empty()) {
		irs::containers::NodeHashMap<column_t, idx_t> remap;
		for (idx_t k = 0; k < injected_virtuals.size(); k++) {
			remap[injected_virtuals[k].first] = logical_count + k;
		}
		for (auto &expr : proj_exprs) {
			ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
			    expr, [&](BoundColumnRefExpression &colref, std::unique_ptr<Expression> &) {
				    auto &binding = colref.BindingMutable();
				    if (binding.table_index != base_index) {
					    return;
				    }
				    auto it = remap.find(binding.column_index.GetIndexUnsafe());
				    if (it != remap.end()) {
					    binding.column_index = ProjectionIndex(it->second);
				    }
			    });
		}
	}

	auto returning_projection = std::make_unique<LogicalProjection>(GenerateTableIndex(), std::move(proj_exprs));
	returning_projection->AddChild(std::move(chain.plan));
	result.plan = std::move(returning_projection);

	auto &properties = GetStatementProperties();
	properties.result_eagerness = ResultEagerness::FORCED;
	properties.return_type = StatementReturnType::QUERY_RESULT;
	AdoptPrivilegeChecks(*returning_binder_owner);
	AdoptStatementProperties(*returning_binder_owner);
	return result;
}

static bool BoundBodyTargetsTable(const LogicalOperator &op, const TableCatalogEntry &table) {
	StackDepth::Check();
	if (op.type == LogicalOperatorType::LOGICAL_INSERT) {
		return &op.Cast<LogicalInsert>().table == &table;
	}
	if (op.type == LogicalOperatorType::LOGICAL_DELETE) {
		return &op.Cast<LogicalDelete>().table == &table;
	}
	if (op.type == LogicalOperatorType::LOGICAL_UPDATE) {
		return &op.Cast<LogicalUpdate>().table == &table;
	}
	for (auto &child : op.children) {
		if (child && BoundBodyTargetsTable(*child, table)) {
			return true;
		}
	}
	return false;
}

// Detects a nested LogicalTrigger in a bound trigger body, which means the body targets a table that itself has a
// FOR EACH ROW trigger (a cascade). Cascades are rejected for now for two reasons:
//  1. Over-firing: the inner trigger's affected-row set gets cross-joined with the outer rows during decorrelation,
//     so it fires once per (outer row x inner row) instead of once per inner row.
//  2. all firings run as one set-based batch against a single snapshot, so a downstream trigger cannot
//     see rows an upstream trigger wrote earlier in the same statement. Correct semantics need per-row execution.
bool BoundBodyContainsTrigger(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_TRIGGER) {
		return true;
	}
	for (auto &child : op.children) {
		if (child && BoundBodyContainsTrigger(*child)) {
			return true;
		}
	}
	return false;
}

std::unique_ptr<BoundStatement> Binder::TryExpandRowTriggers(QueryNode &node,
                                                        std::vector<std::unique_ptr<ParsedExpression>> &returning_list,
                                                        TableCatalogEntry &table, TriggerEventType event_type) {
	auto &expanded_tables = global_binder_state->trigger_expanded_tables;
	if (expanded_tables.find(table) != expanded_tables.end()) {
		return nullptr;
	}
	auto triggers = FiringTriggers(table, TriggerTiming::AFTER, event_type, TriggerForEach::ROW);
	if (triggers.empty()) {
		return nullptr;
	}
	if (node.type == QueryNodeType::INSERT_QUERY_NODE && node.Cast<InsertQueryNode>().on_conflict_info) {
		// Updated rows via ON CONFLICT currently appear in the INSERT affected-row set. This would fire INSERT triggers
		// for those rows. Therefore, the combination is currently rejected.
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("ON CONFLICT is not yet supported on tables with FOR EACH ROW triggers"));
	}
	if (!returning_list.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("RETURNING is not yet supported on tables with FOR EACH ROW triggers"));
	}
	expanded_tables.insert(table);
	auto bound = ExpandRowTriggers(node, returning_list, table, triggers, event_type);
	expanded_tables.erase(table);
	return std::make_unique<BoundStatement>(std::move(bound));
}

std::string Binder::RowScopeName(TriggerEventType event_type) {
	switch (event_type) {
	case TriggerEventType::DELETE_EVENT:
		return "old";
	default:
		return "new";
	}
}

std::unique_ptr<ExpressionBinder> Binder::SetupRowScope(TableIndex table_index, const std::vector<Identifier> &col_names,
                                                   const std::vector<LogicalType> &col_types, const std::string &scope_name) {
	bind_context.AddGenericBinding(table_index, Identifier(scope_name), col_names, col_types);
	auto scope_binder = std::make_unique<ExpressionBinder>(*this, context);
	PushScope(*scope_binder);
	return scope_binder;
}

BoundStatement Binder::ExpandRowTriggers(QueryNode &node, std::vector<std::unique_ptr<ParsedExpression>> &returning_list,
                                         const TableCatalogEntry &table,
                                         const std::vector<std::reference_wrapper<const TriggerCatalogEntry>> &triggers,
                                         TriggerEventType event_type) {
	D_ASSERT(!triggers.empty());
	D_ASSERT(returning_list.empty());
	returning_list.push_back(std::make_unique<StarExpression>());

	auto uuid_suffix = UUID::ToString(UUID::GenerateRandomUUID());
	Identifier base_cte_name(TRIGGER_BASE_CTE_PREFIX + uuid_suffix);

	auto base_cte = std::make_unique<CommonTableExpressionInfo>();
	base_cte->query_node = node.Copy();
	base_cte->materialized = CTEMaterialize::CTE_MATERIALIZE_ALWAYS;
	base_cte->is_trigger_generated = true;

	auto outer = std::make_unique<SelectNode>();
	outer->select_list.push_back(std::make_unique<FunctionExpression>("count_star", std::vector<std::unique_ptr<ParsedExpression>>()));
	auto from_ref = std::make_unique<BaseTableRef>();
	from_ref->SetTable(base_cte_name);
	outer->from_table = std::move(from_ref);
	outer->cte_map.map[base_cte_name] = std::move(base_cte);

	auto bound = BindTriggerChain(*outer, *outer->cte_map.map[base_cte_name]->query_node, std::vector<Identifier>());
	auto &base_mat_cte = bound.plan->Cast<LogicalMaterializedCTE>();
	auto cte_table_idx = base_mat_cte.table_index;

	// proj_idx is the binding source for NEW.col (INSERT) / OLD.col (DELETE) refs in trigger bodies.
	std::vector<Identifier> col_names;
	std::vector<LogicalType> col_types;
	for (auto &col : table.GetColumns().Physical()) {
		col_names.push_back(col.GetName());
		col_types.push_back(col.GetType());
	}

	auto cte_ref_idx = GenerateTableIndex();
	auto cte_ref = std::make_unique<LogicalCTERef>(cte_ref_idx, cte_table_idx, col_types, col_names, false);
	cte_ref->ResolveOperatorTypes();

	auto proj_idx = GenerateTableIndex(); // the table_index for NEW/OLD bindings
	std::vector<std::unique_ptr<Expression>> proj_exprs;
	for (idx_t i = 0; i < col_types.size(); i++) {
		proj_exprs.push_back(std::make_unique<BoundColumnRefExpression>(col_names[i], col_types[i],
		                                                         ColumnBinding(cte_ref_idx, ProjectionIndex(i))));
	}
	auto new_rows_proj = std::make_unique<LogicalProjection>(proj_idx, std::move(proj_exprs));
	new_rows_proj->children.push_back(std::move(cte_ref));
	new_rows_proj->ResolveOperatorTypes();

	auto row_scope_name = RowScopeName(event_type);
	auto new_scope_binder = SetupRowScope(proj_idx, col_names, col_types, row_scope_name);

	std::unique_ptr<LogicalOperator> trigger_plan = std::move(new_rows_proj);
	for (idx_t i = 0; i < triggers.size(); i++) {
		auto &trigger = triggers[i].get();

		auto child_binder = Binder::CreateBinder(context, this);
		child_binder->BindAsTriggerBody(trigger);
		auto body_copy = trigger.trigger_action->Copy();
		auto bound_body = child_binder->Bind(*body_copy);

		CorrelatedColumns corr_cols = std::move(child_binder->correlated_columns);
		if (corr_cols.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("FOR EACH ROW trigger ", SQLQuotedIdentifier::ToString(trigger.name), " on table ",
			                        SQLQuotedIdentifier::ToString(table.name),
			                        " must reference at least one NEW or OLD column in the trigger body (use FOR "
			                        "EACH STATEMENT if row data is not needed)"));
		}

		if (BoundBodyTargetsTable(*bound_body.plan, table)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("FOR EACH ROW trigger ", SQLQuotedIdentifier::ToString(trigger.name), " on table ",
			                        SQLQuotedIdentifier::ToString(table.name),
			                        " writes to the trigger table (self-referential triggers are not supported)"));
		}

		if (BoundBodyContainsTrigger(*bound_body.plan)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("FOR EACH ROW trigger ", SQLQuotedIdentifier::ToString(trigger.name), " on table ",
			                        SQLQuotedIdentifier::ToString(table.name),
			                        " writes to a table that has its own FOR EACH ROW trigger (cascading row triggers "
			                        "are not yet supported)"));
		}

		auto logi_trig = std::make_unique<LogicalTrigger>(trigger.name.GetIdentifierName(), trigger.timing, trigger.event_type,
		                                           std::move(corr_cols));
		logi_trig->children.push_back(std::move(trigger_plan));
		logi_trig->children.push_back(std::move(bound_body.plan));
		logi_trig->ResolveOperatorTypes();
		trigger_plan = std::move(logi_trig);
	}
	// remove row_scope_binder
	PopScope();

	Identifier trigger_cte_name(absl::StrCat(TRIGGER_BODY_CTE_PREFIX, "row_", uuid_suffix));
	auto trigger_cte_idx = GenerateTableIndex();
	auto outer_query = std::move(bound.plan->children[1]);

	auto trigger_mat_cte =
	    std::make_unique<LogicalMaterializedCTE>(trigger_cte_name, trigger_cte_idx, col_types.size(), std::move(trigger_plan),
	                                      std::move(outer_query), CTEMaterialize::CTE_MATERIALIZE_DEFAULT);
	trigger_mat_cte->ResolveOperatorTypes();

	bound.plan->children[1] = std::move(trigger_mat_cte);
	bound.plan->ResolveOperatorTypes();

	auto &properties = GetStatementProperties();
	properties.return_type = StatementReturnType::CHANGED_ROWS;
	properties.result_eagerness = ResultEagerness::FORCED;
	return bound;
}

} // namespace duckdb
