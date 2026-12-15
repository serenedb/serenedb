#include "iresearch/parser/statement/explain_statement.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

ExplainStatement::ExplainStatement(std::unique_ptr<SQLStatement> stmt, ExplainType explain_type,
                                   const ProfilerPrintFormat &format)
    : SQLStatement(StatementType::EXPLAIN_STATEMENT), stmt(std::move(stmt)), explain_type(explain_type),
      format(format) {
}

ExplainStatement::ExplainStatement(const ExplainStatement &other)
    : SQLStatement(other), stmt(other.stmt->Copy()), explain_type(other.explain_type),
      allow_unsupported_sql(other.allow_unsupported_sql), format(other.format) {
}

std::unique_ptr<SQLStatement> ExplainStatement::Copy() const {
	return std::unique_ptr<ExplainStatement>(new ExplainStatement(*this));
}

std::string ExplainStatement::OptionsToString() const {
	if (explain_type == ExplainType::EXPLAIN_SQL) {
		return "(SQL)";
	}
	const bool analyze = explain_type == ExplainType::EXPLAIN_ANALYZE;
	const bool has_format = format != ProfilerPrintFormat::Default();
	if (!analyze && !has_format) {
		return "";
	}
	return absl::StrCat(analyze ? "(ANALYZE" : "(", analyze && has_format ? ", " : "", has_format ? "FORMAT " : "",
	                    has_format ? absl::AsciiStrToUpper(format.ToString()) : std::string(), ")");
}

std::string ExplainStatement::ToString() const {
	const auto options = OptionsToString();
	return absl::StrCat("EXPLAIN", options.empty() ? "" : " ", options, " ", stmt->ToString());
}

} // namespace duckdb
