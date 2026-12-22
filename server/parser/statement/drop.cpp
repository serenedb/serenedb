#include "iresearch/parser/statement/drop_statement.hpp"

namespace duckdb {

DropStatement::DropStatement() : SQLStatement(StatementType::DROP_STATEMENT), info(std::make_unique<DropInfo>()) {
}

DropStatement::DropStatement(const DropStatement &other) : SQLStatement(other), info(other.info->Copy()) {
}

std::unique_ptr<SQLStatement> DropStatement::Copy() const {
	return std::unique_ptr<DropStatement>(new DropStatement(*this));
}

std::string DropStatement::ToString() const {
	return info->ToString();
}

} // namespace duckdb
