#include "iresearch/parser/statement/reindex_statement.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

ReindexStatement::ReindexStatement(QualifiedName index_p, bool concurrently)
    : SQLStatement(StatementType::REINDEX_STATEMENT), index(std::move(index_p)), concurrently(concurrently) {
}

ReindexStatement::ReindexStatement(const ReindexStatement &other)
    : SQLStatement(other), index(other.index), concurrently(other.concurrently) {
}

std::unique_ptr<SQLStatement> ReindexStatement::Copy() const {
	return std::unique_ptr<ReindexStatement>(new ReindexStatement(*this));
}

std::string ReindexStatement::ToString() const {
	return absl::StrCat("REINDEX INDEX ", concurrently ? "CONCURRENTLY " : "", index.ToString(), ";");
}

} // namespace duckdb
