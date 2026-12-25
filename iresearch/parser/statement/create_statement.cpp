#include "iresearch/parser/statement/create_statement.hpp"

namespace duckdb {

CreateStatement::CreateStatement() : SQLStatement(StatementType::CREATE_STATEMENT) {
}

CreateStatement::CreateStatement(const CreateStatement &other) : SQLStatement(other), info(other.info->Copy()) {
}

std::unique_ptr<SQLStatement> CreateStatement::Copy() const {
	return std::unique_ptr<CreateStatement>(new CreateStatement(*this));
}

std::string CreateStatement::ToString() const {
	return info->ToString();
}

} // namespace duckdb
