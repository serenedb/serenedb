#include "iresearch/parser/statement/discard_statement.hpp"

#include <absl/strings/str_cat.h>
#include <magic_enum/magic_enum.hpp>

namespace duckdb {

DiscardStatement::DiscardStatement(DiscardTarget target)
    : SQLStatement(StatementType::DISCARD_STATEMENT), target(target) {
}

DiscardStatement::DiscardStatement(const DiscardStatement &other) : SQLStatement(other), target(other.target) {
}

std::unique_ptr<SQLStatement> DiscardStatement::Copy() const {
	return std::unique_ptr<DiscardStatement>(new DiscardStatement(*this));
}

std::string DiscardStatement::ToString() const {
	return absl::StrCat("DISCARD ", magic_enum::enum_name(target));
}

} // namespace duckdb
