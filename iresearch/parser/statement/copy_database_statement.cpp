#include "iresearch/parser/statement/copy_database_statement.hpp"
#include "iresearch/parser/keyword_helper.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

CopyDatabaseStatement::CopyDatabaseStatement(Identifier from_database_p, Identifier to_database_p,
                                             CopyDatabaseType copy_type)
    : SQLStatement(StatementType::COPY_DATABASE_STATEMENT), from_database(std::move(from_database_p)),
      to_database(std::move(to_database_p)), copy_type(copy_type) {
}

CopyDatabaseStatement::CopyDatabaseStatement(const CopyDatabaseStatement &other)
    : SQLStatement(other), from_database(other.from_database), to_database(other.to_database),
      copy_type(other.copy_type) {
}

std::unique_ptr<SQLStatement> CopyDatabaseStatement::Copy() const {
	return std::unique_ptr<CopyDatabaseStatement>(new CopyDatabaseStatement(*this));
}

std::string CopyDatabaseStatement::ToString() const {
	const auto copy_type_option = [&]() -> std::string_view {
		switch (copy_type) {
		case CopyDatabaseType::COPY_DATA:
			return " (DATA)";
		case CopyDatabaseType::COPY_SCHEMA:
			return " (SCHEMA)";
		case CopyDatabaseType::COPY_SCHEMA_AND_DATA:
			return "";
		}
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unsupported CopyDatabaseType"));
	}();
	return absl::StrCat("COPY FROM DATABASE ", SQLIdentifier::ToString(from_database), " TO ",
	                    SQLIdentifier::ToString(to_database), copy_type_option);
}

} // namespace duckdb
