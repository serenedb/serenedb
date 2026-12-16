#include "iresearch/parser/query_node/insert_query_node.hpp"
#include "iresearch/parser/statement/insert_statement.hpp"
#include "iresearch/parser/keyword_helper.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/tableref/expressionlistref.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <ranges>
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

InsertQueryNode::InsertQueryNode()
    : QueryNode(QueryNodeType::INSERT_QUERY_NODE), qualified_name({Identifier::DefaultSchema()}, Identifier()),
      column_order(InsertColumnOrder::INSERT_BY_POSITION) {
}

namespace {

std::string OnConflictToString(const OnConflictInfo &conflict_info) {
	const bool has_target = !conflict_info.indexed_columns.empty();
	const auto *set_info = conflict_info.set_info.get();
	D_ASSERT(!set_info || conflict_info.action_type == OnConflictAction::UPDATE);
	D_ASSERT(!set_info || set_info->columns.size() == set_info->expressions.size());
	const bool has_set_condition = set_info && set_info->condition;
	return absl::StrCat(
	    " ON CONFLICT ", has_target ? "(" : "",
	    absl::StrJoin(conflict_info.indexed_columns, ", ",
	                  [](std::string *out, const Identifier &column) {
		                  out->append(absl::AsciiStrToLower(column.GetIdentifierName()));
	                  }),
	    has_target ? " )" : "", conflict_info.condition ? " WHERE " : "",
	    conflict_info.condition ? conflict_info.condition->ToString() : std::string(), " ",
	    OnConflictInfo::ActionToString(conflict_info.action_type), set_info ? " SET " : "",
	    absl::StrJoin(std::views::iota(idx_t {0}, set_info ? set_info->columns.size() : 0), ", ",
	                  [&](std::string *out, idx_t i) {
		                  absl::StrAppend(out, absl::AsciiStrToLower(set_info->columns[i].GetIdentifierName()), " = ",
		                                  set_info->expressions[i]->ToString());
	                  }),
	    has_set_condition ? " WHERE " : "", has_set_condition ? set_info->condition->ToString() : std::string());
}

} // namespace

std::string InsertQueryNode::ToString() const {
	const bool or_replace_shorthand_set =
	    on_conflict_info && on_conflict_info->action_type == OnConflictAction::REPLACE;
	const bool has_alias = table_ref && !table_ref->alias.empty();
	const bool has_conflict = !or_replace_shorthand_set && on_conflict_info;
	auto values_list = GetValuesList();
	D_ASSERT(default_values == (!values_list && !select_statement));
	return absl::StrCat(cte_map.ToString(), "INSERT", or_replace_shorthand_set ? " OR REPLACE" : "", " INTO ",
	                    qualified_name.ToString(), has_alias ? " AS " : "",
	                    has_alias ? SQLIdentifier::ToString(table_ref->alias) : std::string(),
	                    column_order == InsertColumnOrder::INSERT_BY_NAME ? " BY NAME" : "",
	                    columns.empty() ? "" : " (", absl::StrJoin(columns, ", ", SQLIdentifierFormatter()),
	                    columns.empty() ? " " : ") ",
	                    values_list        ? values_list->ValuesToString()
	                    : select_statement ? select_statement->ToString()
	                                       : "DEFAULT VALUES",
	                    has_conflict ? OnConflictToString(*on_conflict_info) : std::string(),
	                    returning_list.empty() ? "" : " RETURNING ", SelectListToString(returning_list));
}

bool InsertQueryNode::Equals(const QueryNode *other_p) const {
	if (this == other_p) {
		return true;
	}
	if (!QueryNode::Equals(other_p)) {
		return false;
	}
	auto &other = other_p->Cast<InsertQueryNode>();
	if (qualified_name != other.qualified_name) {
		return false;
	}
	if (columns != other.columns) {
		return false;
	}
	if (default_values != other.default_values) {
		return false;
	}
	if (column_order != other.column_order) {
		return false;
	}
	if (!TableRef::Equals(table_ref, other.table_ref)) {
		return false;
	}
	// compare select_statement
	if (select_statement && other.select_statement) {
		if (!select_statement->Equals(*other.select_statement)) {
			return false;
		}
	} else if (select_statement || other.select_statement) {
		return false;
	}
	if (!OnConflictInfo::Equals(on_conflict_info, other.on_conflict_info)) {
		return false;
	}
	if (returning_list.size() != other.returning_list.size()) {
		return false;
	}
	for (idx_t i = 0; i < returning_list.size(); i++) {
		if (!ParsedExpression::Equals(returning_list[i], other.returning_list[i])) {
			return false;
		}
	}
	return true;
}

std::unique_ptr<QueryNode> InsertQueryNode::Copy() const {
	auto result = std::make_unique<InsertQueryNode>();
	result->qualified_name = qualified_name;
	result->table_location = table_location;
	result->columns = columns;
	result->column_locations = column_locations;
	result->default_values = default_values;
	result->column_order = column_order;
	if (select_statement) {
		result->select_statement = irs::utils::downCast<SelectStatement>(select_statement->Copy());
	}
	for (auto &expr : returning_list) {
		result->returning_list.push_back(expr->Copy());
	}
	if (table_ref) {
		result->table_ref = table_ref->Copy();
	}
	if (on_conflict_info) {
		result->on_conflict_info = on_conflict_info->Copy();
	}
	CopyProperties(*result);
	return std::move(result);
}

optional_ptr<ExpressionListRef> InsertQueryNode::GetValuesList() const {
	if (!select_statement) {
		return nullptr;
	}
	if (select_statement->node->type != QueryNodeType::SELECT_NODE) {
		return nullptr;
	}
	auto &node = select_statement->node->Cast<SelectNode>();
	if (node.where_clause || node.qualify || node.having) {
		return nullptr;
	}
	if (!node.cte_map.map.empty()) {
		return nullptr;
	}
	if (!node.groups.grouping_sets.empty()) {
		return nullptr;
	}
	if (node.aggregate_handling != AggregateHandling::STANDARD_HANDLING) {
		return nullptr;
	}
	if (node.select_list.size() != 1 || node.select_list[0]->GetExpressionType() != ExpressionType::STAR) {
		return nullptr;
	}
	if (!node.from_table || node.from_table->type != TableReferenceType::EXPRESSION_LIST) {
		return nullptr;
	}
	return &node.from_table->Cast<ExpressionListRef>();
}

} // namespace duckdb
