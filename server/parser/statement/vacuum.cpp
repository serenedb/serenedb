#include "iresearch/parser/statement/vacuum_statement.hpp"

namespace duckdb {

VacuumStatement::VacuumStatement(const VacuumOptions &options)
    : SQLStatement(StatementType::VACUUM_STATEMENT), info(std::make_unique<VacuumInfo>(options)) {
}

VacuumStatement::VacuumStatement(const VacuumStatement &other) : SQLStatement(other), info(other.info->Copy()) {
}

std::unique_ptr<SQLStatement> VacuumStatement::Copy() const {
	return std::unique_ptr<VacuumStatement>(new VacuumStatement(*this));
}

std::string VacuumStatement::ToString() const {
	return info->ToString();
}

} // namespace duckdb
