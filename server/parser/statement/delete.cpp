#include "iresearch/parser/statement/delete_statement.hpp"
#include "iresearch/parser/query_node/delete_query_node.hpp"
#include "iresearch/parser/keyword_helper.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

DeleteStatement::DeleteStatement() : SQLStatement(StatementType::DELETE_STATEMENT), node(std::make_unique<DeleteQueryNode>()) {
}

DeleteStatement::DeleteStatement(const DeleteStatement &other)
    : SQLStatement(other), node(irs::utils::downCast<DeleteQueryNode>(other.node->Copy())) {
}

std::string DeleteStatement::ToString() const {
	return node->ToString();
}

std::unique_ptr<SQLStatement> DeleteStatement::Copy() const {
	return std::unique_ptr<DeleteStatement>(new DeleteStatement(*this));
}

} // namespace duckdb
