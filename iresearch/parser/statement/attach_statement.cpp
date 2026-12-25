#include "iresearch/parser/statement/attach_statement.hpp"

namespace duckdb {

AttachStatement::AttachStatement() : SQLStatement(StatementType::ATTACH_STATEMENT) {
}

AttachStatement::AttachStatement(const AttachStatement &other) : SQLStatement(other), info(other.info->Copy()) {
}

std::unique_ptr<SQLStatement> AttachStatement::Copy() const {
	return std::unique_ptr<AttachStatement>(new AttachStatement(*this));
}

std::string AttachStatement::ToString() const {
	return info->ToString();
}

} // namespace duckdb
