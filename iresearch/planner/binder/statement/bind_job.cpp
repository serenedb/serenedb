#include "iresearch/catalog/job_schedule.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parser/parsed_data/create_job_info.hpp"
#include "iresearch/parser/statement/execute_job_statement.hpp"
#include "iresearch/parser/statement/explain_statement.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression_binder/constant_binder.hpp"
#include "iresearch/planner/operator/logical_execute_job.hpp"

namespace duckdb {

static Value FoldJobInterval(Binder &binder, ClientContext &context, std::unique_ptr<ParsedExpression> &expr) {
	ConstantBinder constant_binder(binder, context, "job schedule");
	auto bound = constant_binder.Bind(expr);
	if (bound->HasParameter()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Job schedules cannot have parameters"));
	}
	auto value = ExpressionExecutor::EvaluateScalar(context, *bound, true);
	if (value.IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED), ERR_MSG("Job schedule interval must not be NULL"));
	}
	return value.DefaultCastAs(LogicalType::INTERVAL);
}

void Binder::BindJobSchedule(JobSchedule &schedule, std::unique_ptr<JobScheduleInfo> &parsed_schedule) {
	if (!parsed_schedule) {
		return;
	}
	schedule.kind = parsed_schedule->kind;
	schedule.concurrent = parsed_schedule->concurrent;
	schedule.interval = FoldJobInterval(*this, context, parsed_schedule->interval);
	if (parsed_schedule->offset) {
		schedule.offset = FoldJobInterval(*this, context, parsed_schedule->offset);
	}
	if (parsed_schedule->randomize) {
		schedule.randomize = FoldJobInterval(*this, context, parsed_schedule->randomize);
	}
	parsed_schedule.reset();
}

static void CheckExplainedJobBody(const SQLStatement &body) {
	if (body.type != StatementType::EXPLAIN_STATEMENT) {
		return;
	}
	auto &statement = *body.Cast<ExplainStatement>().stmt;
	if (statement.type == StatementType::TRANSACTION_STATEMENT) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("CREATE JOB body cannot be a transaction statement"));
	}
	if (statement.type == StatementType::MULTI_STATEMENT) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("CREATE JOB body cannot be a statement that runs as several statements"));
	}
}

SchemaCatalogEntry &Binder::BindCreateJobInfo(CreateJobInfo &info) {
	auto &schema = BindCreateSchema(info);
	BindJobSchedule(info.schedule, info.parsed_schedule);
	if (!CreateJobInfo::IsScript(info.body)) {
		CheckExplainedJobBody(*info.body[0]);
		info.SetBody(info.body[0]->ToString());
	}
	return schema;
}

BoundStatement Binder::Bind(ExecuteJobStatement &stmt) {
	auto job = entry_retriever.GetEntry(AclMode::Own, EntryLookupInfo(CatalogType::JOB_ENTRY, BindTableName(stmt.job)),
	                                    OnEntryNotFound::THROW_EXCEPTION);

	BoundStatement result;
	result.names = {"Success"};
	result.types = {LogicalType::BOOLEAN};
	result.plan = std::make_unique<LogicalExecuteJob>(*job);

	auto &properties = GetStatementProperties();
	properties.result_eagerness = ResultEagerness::FORCED;
	properties.return_type = StatementReturnType::NOTHING;
	return result;
}

} // namespace duckdb
