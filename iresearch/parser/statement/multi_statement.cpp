#include "iresearch/parser/statement/multi_statement.hpp"

#include <absl/strings/str_cat.h>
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

unique_ptr<SQLStatement> MultiStatement::Copy() const {
	return unique_ptr<MultiStatement>(new MultiStatement(*this));
}

string MultiStatement::ToString() const {
	auto result = absl::StrJoin(statements, ";",
	                            [](std::string *out, const auto &stmt) { absl::StrAppend(out, stmt->ToString()); });
	result += ";";
	return result;
}

} // namespace duckdb
