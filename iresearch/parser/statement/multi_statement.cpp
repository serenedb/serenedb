#include "iresearch/parser/statement/multi_statement.hpp"

#include <absl/strings/str_join.h>

namespace duckdb {

MultiStatement::MultiStatement() : SQLStatement(StatementType::MULTI_STATEMENT) {
}

MultiStatement::MultiStatement(const MultiStatement &other)
    : SQLStatement(other), written_statement(other.written_statement) {
	for (auto &stmt : other.statements) {
		statements.push_back(stmt->Copy());
	}
}

std::unique_ptr<SQLStatement> MultiStatement::Copy() const {
	return std::unique_ptr<MultiStatement>(new MultiStatement(*this));
}

std::string MultiStatement::ToString() const {
	return absl::StrCat(absl::StrJoin(statements, ";", ToStringFormatter()), ";");
}

} // namespace duckdb
