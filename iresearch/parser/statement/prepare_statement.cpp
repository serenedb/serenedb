#include "iresearch/parser/statement/prepare_statement.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/common/string_util.hpp"

namespace duckdb {

PrepareStatement::PrepareStatement() : SQLStatement(StatementType::PREPARE_STATEMENT), statement(nullptr), name("") {
}

PrepareStatement::PrepareStatement(const PrepareStatement &other)
    : SQLStatement(other), statement(other.statement->Copy()), name(other.name),
      parameter_type_hints(other.parameter_type_hints), parameter_values(other.parameter_values) {
}

std::unique_ptr<SQLStatement> PrepareStatement::Copy() const {
	return std::unique_ptr<PrepareStatement>(new PrepareStatement(*this));
}

std::string PrepareStatement::ToString() const {
	std::vector<const LogicalType *> hints;
	for (idx_t i = 1;; i++) {
		auto hint = parameter_type_hints.find(absl::StrCat(i));
		if (hint == parameter_type_hints.end()) {
			break;
		}
		hints.push_back(&hint->second);
	}
	// NOTE: We expect SQLStatement->ToString() to always end in a ';' ^
	return absl::StrCat("PREPARE ", SQLIdentifier::ToString(name), hints.empty() ? "" : "(",
	                    absl::StrJoin(hints, ", ", ToStringFormatter()), hints.empty() ? "" : ")", " AS ",
	                    statement->ToString());
}

} // namespace duckdb
