#include "iresearch/parser/statement/export_statement.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/parser/parsed_data/copy_info.hpp"

namespace duckdb {

ExportStatement::ExportStatement(std::unique_ptr<CopyInfo> info)
    : SQLStatement(StatementType::EXPORT_STATEMENT), info(std::move(info)) {
}

ExportStatement::ExportStatement(const ExportStatement &other)
    : SQLStatement(other), info(other.info->Copy()), database(other.database) {
}

std::unique_ptr<SQLStatement> ExportStatement::Copy() const {
	return std::unique_ptr<ExportStatement>(new ExportStatement(*this));
}

std::string ExportStatement::ToString() const {
	D_ASSERT(info->is_from == false);
	const bool has_database = !database.empty();
	return absl::StrCat("EXPORT DATABASE", has_database ? " " : "",
	                    has_database ? SQLIdentifier::ToString(database, false) : std::string(),
	                    has_database ? " TO " : " ", SQLString::ToString(info->file_path), info->CopyOptionsToString(),
	                    ";");
}

} // namespace duckdb
