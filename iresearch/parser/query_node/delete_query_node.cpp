#include "iresearch/parser/query_node/delete_query_node.hpp"
#include "iresearch/parser/keyword_helper.hpp"
#include "iresearch/common/string_util.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

DeleteQueryNode::DeleteQueryNode() : QueryNode(QueryNodeType::DELETE_QUERY_NODE) {
}

string DeleteQueryNode::ToString() const {
	if (is_truncate) {
	const auto table_formatter = [](std::string *out, const unique_ptr<TableRef> &target) {
		out->append(target->ToString());
	};
	if (is_truncate) {
		return absl::StrCat("TRUNCATE ",
		                    truncate_group.empty() ? table->ToString()
		                                           : absl::StrJoin(truncate_group, ", ", table_formatter),
		                    truncate_restart_identity ? " RESTART IDENTITY" : "", truncate_cascade ? " CASCADE" : "");
	}
	auto result = absl::StrCat(cte_map.ToString(), "DELETE FROM ", table->ToString());
	if (!using_clauses.empty()) {
		absl::StrAppend(&result, " USING ", absl::StrJoin(using_clauses, ", ", table_formatter));
	}
	if (condition) {
		absl::StrAppend(&result, " WHERE ", condition->ToString());
	}
	if (!returning_list.empty()) {
		absl::StrAppend(&result, " RETURNING ", SelectListToString(returning_list));
	}
	return result;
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

unique_ptr<QueryNode> DeleteQueryNode::Copy() const {
	auto result = make_uniq<DeleteQueryNode>();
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
