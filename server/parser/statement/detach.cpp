#include "iresearch/parser/statement/detach_statement.hpp"

namespace duckdb {

DetachStatement::DetachStatement() : SQLStatement(StatementType::DETACH_STATEMENT) {
}

DetachStatement::DetachStatement(const DetachStatement &other) : SQLStatement(other), info(other.info->Copy()) {
}

std::unique_ptr<SQLStatement> DetachStatement::Copy() const {
	return std::unique_ptr<DetachStatement>(new DetachStatement(*this));
}

std::string DetachStatement::ToString() const {
	return info->ToString();
}

} // namespace duckdb
