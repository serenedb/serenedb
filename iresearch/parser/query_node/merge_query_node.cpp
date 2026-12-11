#include "iresearch/parser/query_node/merge_query_node.hpp"
#include "iresearch/parser/statement/merge_into_statement.hpp"
#include "iresearch/parser/keyword_helper.hpp"
#include "iresearch/common/string_util.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

MergeQueryNode::MergeQueryNode() : QueryNode(QueryNodeType::MERGE_QUERY_NODE) {
}

string MergeQueryNode::ActionConditionToString(MergeActionCondition condition) {
	switch (condition) {
	case MergeActionCondition::WHEN_MATCHED:
		return "WHEN MATCHED";
	case MergeActionCondition::WHEN_NOT_MATCHED_BY_TARGET:
		return "WHEN NOT MATCHED";
	case MergeActionCondition::WHEN_NOT_MATCHED_BY_SOURCE:
		return "WHEN NOT MATCHED BY SOURCE";
	default:
		throw InternalException("Unknown match condition");
	}
}

string MergeQueryNode::ToString() const {
	auto result = absl::StrCat(cte_map.ToString(), "MERGE INTO ", target->ToString(), " USING ", source->ToString());
	if (join_condition) {
		absl::StrAppend(&result, " ON ", join_condition->ToString());
	} else {
		absl::StrAppend(&result, " USING (",
		                absl::StrJoin(using_columns, ", ",
		                              [](std::string *out, const Identifier &column) {
			                              out->append(column.GetIdentifierName());
		                              }),
		                ")");
	}
	for (auto &entry : actions) {
		for (auto &action : entry.second) {
			absl::StrAppend(&result, " ", MergeQueryNode::ActionConditionToString(entry.first), " ", action->ToString());
		}
	}
	if (!returning_list.empty()) {
		absl::StrAppend(&result, " RETURNING ", SelectListToString(returning_list));
	}
	return result;
}

bool MergeQueryNode::Equals(const QueryNode *other_p) const {
	if (this == other_p) {
		return true;
	}
	if (!QueryNode::Equals(other_p)) {
		return false;
	}
	auto &other = other_p->Cast<MergeQueryNode>();
	if (!TableRef::Equals(target, other.target)) {
		return false;
	}
	if (!TableRef::Equals(source, other.source)) {
		return false;
	}
	if (!ParsedExpression::Equals(join_condition, other.join_condition)) {
		return false;
	}
	if (using_columns != other.using_columns) {
		return false;
	}
	if (actions.size() != other.actions.size()) {
		return false;
	}
	for (auto &entry : actions) {
		auto other_entry = other.actions.find(entry.first);
		if (other_entry == other.actions.end()) {
			return false;
		}
		if (entry.second.size() != other_entry->second.size()) {
			return false;
		}
		for (idx_t i = 0; i < entry.second.size(); i++) {
			if (!MergeIntoAction::Equals(*entry.second[i], *other_entry->second[i])) {
				return false;
			}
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

unique_ptr<QueryNode> MergeQueryNode::Copy() const {
	auto result = make_uniq<MergeQueryNode>();
	result->target = target ? target->Copy() : nullptr;
	result->source = source ? source->Copy() : nullptr;
	result->join_condition = join_condition ? join_condition->Copy() : nullptr;
	result->using_columns = using_columns;
	for (auto &entry : actions) {
		auto &action_list = result->actions[entry.first];
		for (auto &action : entry.second) {
			action_list.push_back(action->Copy());
		}
	}
	for (auto &expr : returning_list) {
		result->returning_list.push_back(expr->Copy());
	}
	CopyProperties(*result);
	return std::move(result);
}

} // namespace duckdb
