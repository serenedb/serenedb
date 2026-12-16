#include "iresearch/parser/statement/checkpoint_statement.hpp"

#include <absl/strings/str_cat.h>
#include "iresearch/common/sql_identifier.hpp"

namespace duckdb {

CheckpointStatement::CheckpointStatement(bool force, Identifier database_p)
    : SQLStatement(StatementType::CHECKPOINT_STATEMENT), force(force), database(std::move(database_p)) {
}

CheckpointStatement::CheckpointStatement(const CheckpointStatement &other)
    : SQLStatement(other), force(other.force), database(other.database) {
}

std::unique_ptr<SQLStatement> CheckpointStatement::Copy() const {
	return std::unique_ptr<CheckpointStatement>(new CheckpointStatement(*this));
}

std::string CheckpointStatement::ToString() const {
	auto result = absl::StrCat(force ? "FORCE " : "", "CHECKPOINT");
	if (!database.empty()) {
		absl::StrAppend(&result, " ", SQLIdentifier::ToString(database));
	}
	return result;
}

} // namespace duckdb
