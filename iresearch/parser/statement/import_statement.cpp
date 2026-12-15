#include "iresearch/parser/statement/import_statement.hpp"
#include "iresearch/parser/keyword_helper.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

ImportStatement::ImportStatement(std::string directory_p)
    : SQLStatement(StatementType::IMPORT_STATEMENT), directory(std::move(directory_p)) {
}

ImportStatement::ImportStatement(const ImportStatement &other) : SQLStatement(other), directory(other.directory) {
}

std::unique_ptr<SQLStatement> ImportStatement::Copy() const {
	return std::unique_ptr<ImportStatement>(new ImportStatement(*this));
}

std::string ImportStatement::ToString() const {
	return absl::StrCat("IMPORT DATABASE ", KeywordHelper::WriteQuotedAndEscaped(directory, '\''), ";");
}

} // namespace duckdb
