#include "iresearch/parser/statement/prepare_statement.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/common/to_string.hpp"

namespace duckdb {

PrepareStatement::PrepareStatement() : SQLStatement(StatementType::PREPARE_STATEMENT), statement(nullptr), name("") {
}

PrepareStatement::PrepareStatement(const PrepareStatement &other)
    : SQLStatement(other), statement(other.statement->Copy()), name(other.name),
      parameter_type_hints(other.parameter_type_hints) {
}

unique_ptr<SQLStatement> PrepareStatement::Copy() const {
	return unique_ptr<PrepareStatement>(new PrepareStatement(*this));
}

string PrepareStatement::ToString() const {
	auto result = absl::StrCat("PREPARE ", SQLIdentifier::ToString(name));
	for (idx_t i = 1;; i++) {
		auto hint = parameter_type_hints.find(to_string(i));
		if (hint == parameter_type_hints.end()) {
			result += i == 1 ? "" : ")";
			break;
		}
		absl::StrAppend(&result, i == 1 ? "(" : ", ", hint->second.ToString());
	}
	absl::StrAppend(&result, " AS ", statement->ToString());
	// NOTE: We expect SQLStatement->ToString() to always end in a ';' ^
	return result;
}

} // namespace duckdb
