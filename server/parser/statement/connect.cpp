#include "iresearch/parser/statement/connect_statement.hpp"

namespace duckdb {

ConnectStatement::ConnectStatement() : SQLStatement(StatementType::CONNECT_STATEMENT) {
}

ConnectStatement::ConnectStatement(const ConnectStatement &other) : SQLStatement(other), info(other.info->Copy()) {
}

std::unique_ptr<SQLStatement> ConnectStatement::Copy() const {
	return std::unique_ptr<ConnectStatement>(new ConnectStatement(*this));
}

std::string ConnectStatement::ToString() const {
	return info->ToString();
}

} // namespace duckdb
