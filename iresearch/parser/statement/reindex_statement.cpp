#include "iresearch/parser/statement/reindex_statement.hpp"
#include "iresearch/common/string_util.hpp"

namespace duckdb {

ReindexStatement::ReindexStatement(QualifiedName index_p, bool concurrently)
    : SQLStatement(StatementType::REINDEX_STATEMENT), index(std::move(index_p)), concurrently(concurrently) {
}

ReindexStatement::ReindexStatement(const ReindexStatement &other)
    : SQLStatement(other), index(other.index), concurrently(other.concurrently) {
}

unique_ptr<SQLStatement> ReindexStatement::Copy() const {
	return unique_ptr<ReindexStatement>(new ReindexStatement(*this));
}

string ReindexStatement::ToString() const {
	return StringUtil::Format("REINDEX INDEX %s%s;", concurrently ? "CONCURRENTLY " : "", index.ToString());
}

} // namespace duckdb
