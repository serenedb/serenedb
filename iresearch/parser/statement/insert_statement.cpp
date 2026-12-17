#include "iresearch/parser/statement/insert_statement.hpp"
#include "iresearch/parser/query_node/insert_query_node.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

OnConflictInfo::OnConflictInfo() : action_type(OnConflictAction::THROW) {
}

OnConflictInfo::OnConflictInfo(const OnConflictInfo &other)
    : action_type(other.action_type), indexed_columns(other.indexed_columns) {
	if (other.set_info) {
		set_info = other.set_info->Copy();
	}
	if (other.condition) {
		condition = other.condition->Copy();
	}
}

std::unique_ptr<OnConflictInfo> OnConflictInfo::Copy() const {
	return std::unique_ptr<OnConflictInfo>(new OnConflictInfo(*this));
}

bool OnConflictInfo::Equals(const std::unique_ptr<OnConflictInfo> &left, const std::unique_ptr<OnConflictInfo> &right) {
	if (!left && !right) {
		return true;
	}
	if (!left || !right) {
		return false;
	}
	if (left->action_type != right->action_type) {
		return false;
	}
	if (left->indexed_columns != right->indexed_columns) {
		return false;
	}
	if (!UpdateSetInfo::Equals(left->set_info, right->set_info)) {
		return false;
	}
	if (!ParsedExpression::Equals(left->condition, right->condition)) {
		return false;
	}
	return true;
}

InsertStatement::InsertStatement() : SQLStatement(StatementType::INSERT_STATEMENT), node(std::make_unique<InsertQueryNode>()) {
}

InsertStatement::InsertStatement(const InsertStatement &other)
    : SQLStatement(other), node(irs::utils::downCast<InsertQueryNode>(other.node->Copy())) {
}

std::string_view OnConflictInfo::ActionToString(OnConflictAction action) {
	switch (action) {
	case OnConflictAction::NOTHING:
		return "DO NOTHING";
	case OnConflictAction::REPLACE:
	case OnConflictAction::UPDATE:
		return "DO UPDATE";
	case OnConflictAction::THROW:
		// Explicitly left empty, for ToString purposes
		return "";
	default: {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("type not implemented for OnConflictActionType"));
	}
	}
}

std::string InsertStatement::ToString() const {
	return node->ToString();
}

std::unique_ptr<SQLStatement> InsertStatement::Copy() const {
	return std::unique_ptr<InsertStatement>(new InsertStatement(*this));
}

} // namespace duckdb
