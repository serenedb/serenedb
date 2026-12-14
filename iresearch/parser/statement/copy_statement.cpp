#include "iresearch/parser/statement/copy_statement.hpp"

namespace duckdb {

CopyStatement::CopyStatement() : SQLStatement(StatementType::COPY_STATEMENT), info(std::make_unique<CopyInfo>()) {
}

CopyStatement::CopyStatement(const CopyStatement &other) : SQLStatement(other), info(other.info->Copy()) {
}

std::string CopyStatement::ToString() const {
	return info->ToString();
}

std::unique_ptr<SQLStatement> CopyStatement::Copy() const {
	return std::unique_ptr<CopyStatement>(new CopyStatement(*this));
}

} // namespace duckdb
