#include "iresearch/parser/statement/call_statement.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

CallStatement::CallStatement() : SQLStatement(StatementType::CALL_STATEMENT) {
}

CallStatement::CallStatement(const CallStatement &other) : SQLStatement(other), function(other.function->Copy()) {
}

unique_ptr<SQLStatement> CallStatement::Copy() const {
	return unique_ptr<CallStatement>(new CallStatement(*this));
}

string CallStatement::ToString() const {
	return absl::StrCat("CALL ", function->ToString(), ";");
}

} // namespace duckdb
