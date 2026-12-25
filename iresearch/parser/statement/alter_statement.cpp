#include "iresearch/parser/statement/alter_statement.hpp"

namespace duckdb {

AlterStatement::AlterStatement() : SQLStatement(StatementType::ALTER_STATEMENT) {
}

AlterStatement::AlterStatement(const AlterStatement &other) : SQLStatement(other), info(other.info->Copy()) {
}

std::unique_ptr<SQLStatement> AlterStatement::Copy() const {
	return std::unique_ptr<AlterStatement>(new AlterStatement(*this));
}

std::string AlterStatement::ToString() const {
	return info->ToString();
}

} // namespace duckdb
