#include "iresearch/parser/statement/merge_into_statement.hpp"
#include "iresearch/parser/keyword_helper.hpp"
#include "iresearch/parser/query_node/merge_query_node.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

MergeIntoStatement::MergeIntoStatement()
    : SQLStatement(StatementType::MERGE_INTO_STATEMENT), node(std::make_unique<MergeQueryNode>()) {
}

MergeIntoStatement::MergeIntoStatement(const MergeIntoStatement &other)
    : SQLStatement(other), node(irs::utils::downCast<MergeQueryNode>(other.node->Copy())) {
}

std::string MergeIntoStatement::ToString() const {
	return node->ToString();
}

std::unique_ptr<SQLStatement> MergeIntoStatement::Copy() const {
	return std::unique_ptr<MergeIntoStatement>(new MergeIntoStatement(*this));
}

bool MergeIntoAction::Equals(const MergeIntoAction &left, const MergeIntoAction &right) {
	if (left.action_type != right.action_type) {
		return false;
	}
	if (!ParsedExpression::Equals(left.condition, right.condition)) {
		return false;
	}
	if (!UpdateSetInfo::Equals(left.update_info, right.update_info)) {
		return false;
	}
	if (left.insert_columns != right.insert_columns) {
		return false;
	}
	if (left.column_order != right.column_order) {
		return false;
	}
	if (left.default_values != right.default_values) {
		return false;
	}
	if (left.exclude_columns != right.exclude_columns) {
		return false;
	}
	if (left.on_conflict_update != right.on_conflict_update) {
		return false;
	}
	if (left.expressions.size() != right.expressions.size()) {
		return false;
	}
	for (idx_t i = 0; i < left.expressions.size(); i++) {
		if (!ParsedExpression::Equals(left.expressions[i], right.expressions[i])) {
			return false;
		}
	}
	return true;
}

std::string MergeIntoAction::ToString() const {
	std::string result = condition ? absl::StrCat(" AND ", condition->ToString(), " THEN ") : "THEN ";
	const std::string_view by_name = column_order == InsertColumnOrder::INSERT_BY_NAME ? "BY NAME " : "";
	switch (action_type) {
	case MergeActionType::MERGE_UPDATE:
		absl::StrAppend(&result, "UPDATE ", by_name, update_info ? update_info->ToString() : "");
		break;
	case MergeActionType::MERGE_DELETE:
		result += "DELETE";
		break;
	case MergeActionType::MERGE_INSERT:
		absl::StrAppend(&result, "INSERT ", by_name, insert_columns.empty() ? "" : "(",
		                absl::StrJoin(insert_columns, ", ",
		                              [](std::string *out, const Identifier &column) {
			                              out->append(SQLIdentifier::ToString(column.GetIdentifierName(), false));
		                              }),
		                insert_columns.empty() ? "" : ") ",
		                expressions.empty() ? (default_values ? "DEFAULT VALUES" : "*") : "VALUES (",
		                absl::StrJoin(expressions, ", ", ToStringFormatter()), expressions.empty() ? "" : ")");
		break;
	case MergeActionType::MERGE_DO_NOTHING:
		result += "DO NOTHING";
		break;
	case MergeActionType::MERGE_ERROR:
		absl::StrAppend(&result, "ERROR", expressions.empty() ? "" : " ",
		                expressions.empty() ? std::string() : expressions[0]->ToString());
		break;
	default:
		throw InternalException("Unsupported merge action in ToString");
	}
	return result;
}

std::unique_ptr<MergeIntoAction> MergeIntoAction::Copy() const {
	auto result = std::make_unique<MergeIntoAction>();
	result->action_type = action_type;
	result->condition = condition ? condition->Copy() : nullptr;
	result->update_info = update_info ? update_info->Copy() : nullptr;
	result->insert_columns = insert_columns;
	result->default_values = default_values;
	result->column_order = column_order;
	result->exclude_columns = exclude_columns;
	result->on_conflict_update = on_conflict_update;
	for (auto &expr : expressions) {
		result->expressions.push_back(expr->Copy());
	}
	return result;
}

} // namespace duckdb
