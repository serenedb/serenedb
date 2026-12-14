#include "iresearch/parser/query_node/delete_query_node.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

DeleteQueryNode::DeleteQueryNode() : QueryNode(QueryNodeType::DELETE_QUERY_NODE) {
}

std::string DeleteQueryNode::ToString() const {
	if (is_truncate) {
		return absl::StrCat("TRUNCATE ",
		                    truncate_group.empty() ? table->ToString()
		                                           : absl::StrJoin(truncate_group, ", ", ToStringFormatter()),
		                    truncate_restart_identity ? " RESTART IDENTITY" : "", truncate_cascade ? " CASCADE" : "");
	}
	const bool has_using = !using_clauses.empty();
	const bool has_returning = !returning_list.empty();
	return absl::StrCat(cte_map.ToString(), "DELETE FROM ", table->ToString(), has_using ? " USING " : "",
	                    absl::StrJoin(using_clauses, ", ", ToStringFormatter()), condition ? " WHERE " : "",
	                    condition ? condition->ToString() : std::string(), has_returning ? " RETURNING " : "",
	                    SelectListToString(returning_list));
}

bool DeleteQueryNode::Equals(const QueryNode *other_p) const {
	if (this == other_p) {
		return true;
	}
	if (!QueryNode::Equals(other_p)) {
		return false;
	}
	auto &other = other_p->Cast<DeleteQueryNode>();
	if (is_truncate != other.is_truncate || truncate_cascade != other.truncate_cascade ||
	    truncate_restart_identity != other.truncate_restart_identity) {
		return false;
	}
	if (truncate_group.size() != other.truncate_group.size()) {
		return false;
	}
	for (idx_t i = 0; i < truncate_group.size(); i++) {
		if (!TableRef::Equals(truncate_group[i], other.truncate_group[i])) {
			return false;
		}
	}
	if (!TableRef::Equals(table, other.table)) {
		return false;
	}
	if (!ParsedExpression::Equals(condition, other.condition)) {
		return false;
	}
	if (using_clauses.size() != other.using_clauses.size()) {
		return false;
	}
	for (idx_t i = 0; i < using_clauses.size(); i++) {
		if (!TableRef::Equals(using_clauses[i], other.using_clauses[i])) {
			return false;
		}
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

std::unique_ptr<QueryNode> DeleteQueryNode::Copy() const {
	auto result = std::make_unique<DeleteQueryNode>();
	result->table = table->Copy();
	if (condition) {
		result->condition = condition->Copy();
	}
	for (auto &using_clause : using_clauses) {
		result->using_clauses.push_back(using_clause->Copy());
	}
	for (auto &expr : returning_list) {
		result->returning_list.push_back(expr->Copy());
	}
	result->is_truncate = is_truncate;
	result->truncate_cascade = truncate_cascade;
	result->truncate_restart_identity = truncate_restart_identity;
	for (auto &target : truncate_group) {
		result->truncate_group.push_back(target->Copy());
	}
	CopyProperties(*result);
	return std::move(result);
}

} // namespace duckdb
