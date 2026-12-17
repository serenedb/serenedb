#pragma once

#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/parser/sql_statement.hpp"

namespace duckdb {

class ReindexStatement : public SQLStatement {
public:
	static constexpr const StatementType TYPE = StatementType::REINDEX_STATEMENT;

public:
	ReindexStatement(QualifiedName index, bool concurrently);

	QualifiedName index;
	bool concurrently;

protected:
	ReindexStatement(const ReindexStatement &other);

public:
	std::unique_ptr<SQLStatement> Copy() const override;
	std::string ToString() const override;
};

} // namespace duckdb
