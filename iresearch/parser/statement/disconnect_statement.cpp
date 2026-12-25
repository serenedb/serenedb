#include "iresearch/parser/statement/disconnect_statement.hpp"

namespace duckdb {

DisconnectStatement::DisconnectStatement() : SQLStatement(StatementType::DISCONNECT_STATEMENT) {
}

DisconnectStatement::DisconnectStatement(const DisconnectStatement &other)
    : SQLStatement(other), info(other.info->Copy()) {
}

std::unique_ptr<SQLStatement> DisconnectStatement::Copy() const {
	return std::unique_ptr<DisconnectStatement>(new DisconnectStatement(*this));
}

std::string DisconnectStatement::ToString() const {
	return info->ToString();
}

} // namespace duckdb
