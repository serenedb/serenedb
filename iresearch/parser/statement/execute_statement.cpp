#include "iresearch/parser/statement/execute_statement.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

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

std::unique_ptr<SQLStatement> ExecuteStatement::Copy() const {
	return std::unique_ptr<ExecuteStatement>(new ExecuteStatement(*this));
}

std::string ExecuteStatement::ToString() const {
	const auto named = absl::StrJoin(named_values, ", ", [](std::string *out, const auto &val) {
		absl::StrAppend(out, SQLIdentifier::ToString(val.first), " := ", val.second->ToString());
	});
	const auto bound = absl::StrJoin(bound_values, ", ", [](std::string *out, const auto &val) {
		absl::StrAppend(out, SQLIdentifier::ToString(val.first), " := ", val.second.GetValue().ToSQLString());
	});
	const bool has_values = !named_values.empty() || !bound_values.empty();
	return absl::StrCat("EXECUTE ", SQLIdentifier::ToString(name), has_values ? "(" : "", named,
	                    !named_values.empty() && !bound_values.empty() ? ", " : "", bound, has_values ? ")" : "", ";");
}

} // namespace duckdb
