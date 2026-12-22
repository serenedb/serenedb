#pragma once

#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/parser/sql_statement.hpp"

namespace duckdb {

class ExecuteJobStatement : public SQLStatement {
public:
	static constexpr const StatementType TYPE = StatementType::EXECUTE_JOB_STATEMENT;

public:
	explicit ExecuteJobStatement(QualifiedName job);

	QualifiedName job;

protected:
	ExecuteJobStatement(const ExecuteJobStatement &other);

public:
	std::unique_ptr<SQLStatement> Copy() const override;
	std::string ToString() const override;
};

} // namespace duckdb
