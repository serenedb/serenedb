#include "iresearch/parser/statement/execute_job_statement.hpp"

namespace duckdb {

ExecuteJobStatement::ExecuteJobStatement(QualifiedName job_p)
    : SQLStatement(StatementType::EXECUTE_JOB_STATEMENT), job(std::move(job_p)) {
}

ExecuteJobStatement::ExecuteJobStatement(const ExecuteJobStatement &other) : SQLStatement(other), job(other.job) {
}

std::unique_ptr<SQLStatement> ExecuteJobStatement::Copy() const {
	return std::unique_ptr<ExecuteJobStatement>(new ExecuteJobStatement(*this));
}

std::string ExecuteJobStatement::ToString() const {
	return "EXECUTE JOB " + job.ToString();
}

} // namespace duckdb
