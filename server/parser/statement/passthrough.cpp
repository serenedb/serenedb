#include "server/parser/statement/passthrough.hpp"

namespace duckdb {

PassthroughStatement::PassthroughStatement() : SQLStatement(StatementType::PASSTHROUGH_STATEMENT) {
}

std::unique_ptr<SQLStatement> PassthroughStatement::Copy() const {
	return std::unique_ptr<PassthroughStatement>(new PassthroughStatement(*this));
}

std::string PassthroughStatement::ToString() const {
	return query;
}

} // namespace duckdb
