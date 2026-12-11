#include "iresearch/parser/statement/execute_statement.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/sql_identifier.hpp"

namespace duckdb {

ExecuteStatement::ExecuteStatement() : SQLStatement(StatementType::EXECUTE_STATEMENT) {
}

ExecuteStatement::ExecuteStatement(const ExecuteStatement &other)
    : SQLStatement(other), name(other.name), bound_values(other.bound_values) {
	for (const auto &item : other.named_values) {
		named_values.emplace(std::make_pair(item.first, item.second->Copy()));
	}
}

unique_ptr<SQLStatement> ExecuteStatement::Copy() const {
	return unique_ptr<ExecuteStatement>(new ExecuteStatement(*this));
}

string ExecuteStatement::ToString() const {
	auto result = absl::StrCat("EXECUTE ", SQLIdentifier::ToString(name));
	std::string_view separator = "(";
	for (auto &val : named_values) {
		absl::StrAppend(&result, separator, SQLIdentifier::ToString(val.first), " := ", val.second->ToString());
		separator = ", ";
	}
	for (auto &val : bound_values) {
		absl::StrAppend(&result, separator, SQLIdentifier::ToString(val.first), " := ",
		                val.second.GetValue().ToSQLString());
		separator = ", ";
	}
	absl::StrAppend(&result, named_values.empty() && bound_values.empty() ? "" : ")", ";");
	return result;
}

} // namespace duckdb
