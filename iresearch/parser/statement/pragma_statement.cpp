#include "iresearch/parser/statement/pragma_statement.hpp"

namespace duckdb {

PragmaStatement::PragmaStatement() : SQLStatement(StatementType::PRAGMA_STATEMENT), info(std::make_unique<PragmaInfo>()) {
}

PragmaStatement::PragmaStatement(const PragmaStatement &other) : SQLStatement(other), info(other.info->Copy()) {
}

std::unique_ptr<SQLStatement> PragmaStatement::Copy() const {
	return std::unique_ptr<PragmaStatement>(new PragmaStatement(*this));
}

std::string PragmaStatement::ToString() const {
	return info->ToString();
}

} // namespace duckdb
