#include "iresearch/parser/statement/update_statement.hpp"
#include "iresearch/parser/query_node/update_query_node.hpp"
#include "iresearch/parser/keyword_helper.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <ranges>
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

UpdateSetInfo::UpdateSetInfo() {
}

UpdateSetInfo::UpdateSetInfo(const UpdateSetInfo &other) : columns(other.columns) {
	if (other.condition) {
		condition = other.condition->Copy();
	}
	for (auto &expr : other.expressions) {
		expressions.emplace_back(expr->Copy());
	}
}

std::string UpdateSetInfo::ToString() const {
	D_ASSERT(columns.size() == expressions.size());
	return absl::StrCat("SET ",
	                    absl::StrJoin(std::views::iota(size_t {0}, columns.size()), ", ", [&](std::string *out, size_t i) {
		                    absl::StrAppend(out, SQLIdentifier::ToString(columns[i].GetIdentifierName(), false), " = ",
		                                    expressions[i]->ToString());
	                    }));
}

std::unique_ptr<UpdateSetInfo> UpdateSetInfo::Copy() const {
	return std::unique_ptr<UpdateSetInfo>(new UpdateSetInfo(*this));
}

bool UpdateSetInfo::Equals(const std::unique_ptr<UpdateSetInfo> &left, const std::unique_ptr<UpdateSetInfo> &right) {
	if (!left && !right) {
		return true;
	}
	if (!left || !right) {
		return false;
	}
	if (left->columns != right->columns) {
		return false;
	}
	if (left->expressions.size() != right->expressions.size()) {
		return false;
	}
	for (idx_t i = 0; i < left->expressions.size(); i++) {
		if (!ParsedExpression::Equals(left->expressions[i], right->expressions[i])) {
			return false;
		}
	}
	return ParsedExpression::Equals(left->condition, right->condition);
}

UpdateStatement::UpdateStatement() : SQLStatement(StatementType::UPDATE_STATEMENT), node(std::make_unique<UpdateQueryNode>()) {
}

UpdateStatement::~UpdateStatement() = default;

UpdateStatement::UpdateStatement(const UpdateStatement &other)
    : SQLStatement(other), node(irs::utils::downCast<UpdateQueryNode>(other.node->Copy())) {
}

std::string UpdateStatement::ToString() const {
	return node->ToString();
}

std::unique_ptr<SQLStatement> UpdateStatement::Copy() const {
	return std::unique_ptr<UpdateStatement>(new UpdateStatement(*this));
}

} // namespace duckdb
