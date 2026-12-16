#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/parsed_data/create_job_info.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/parser/statement/multi_statement.hpp"

namespace duckdb {

std::unique_ptr<CreateStatement>
PEGTransformerFactory::TransformCreateJobStmt(PEGTransformer &transformer, const std::optional<bool> &if_not_exists,
                                              const QualifiedName &qualified_name, JobScheduleInfo job_schedule,
                                              const std::optional<bool> &job_suspended, std::unique_ptr<SQLStatement> statement) {
	transformer.PivotEntryCheck("job");
	if (statement->type == StatementType::MULTI_STATEMENT && statement->query.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("CREATE JOB body cannot be a statement that runs as several statements, unless it is "
		                        "quoted: AS $$ ... $$"));
	}
	if (transformer.ParamCount() > 0) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_PARAMETER), ERR_MSG("CREATE JOB cannot have parameters"));
	}
	auto result = std::make_unique<CreateStatement>();
	auto info = std::make_unique<CreateJobInfo>();
	if (statement->type == StatementType::MULTI_STATEMENT) {
		info->body = std::move(statement->Cast<MultiStatement>().statements);
	} else {
		info->body.push_back(std::move(statement));
	}
	if (info->body.size() == 1 && info->body[0]->type == StatementType::TRANSACTION_STATEMENT) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("CREATE JOB body cannot be a transaction statement"));
	}
	info->SetQualifiedName(qualified_name);
	info->on_conflict = if_not_exists ? OnCreateConflict::IGNORE_ON_CONFLICT : OnCreateConflict::ERROR_ON_CONFLICT;
	info->parsed_schedule = std::make_unique<JobScheduleInfo>(std::move(job_schedule));
	info->suspended = job_suspended && *job_suspended;
	result->info = std::move(info);
	return result;
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformJobScript(PEGTransformer &transformer,
                                                                   const std::string &string_literal) {
	Parser parser(transformer.options);
	parser.ParseQuery(string_literal);
	if (parser.statements.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("CREATE JOB body cannot be empty"));
	}
	for (auto &statement : parser.statements) {
		if (!statement->named_param_map.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_PARAMETER), ERR_MSG("CREATE JOB cannot have parameters"));
		}
	}
	auto script = std::make_unique<MultiStatement>();
	script->statements = std::move(parser.statements);
	script->query = string_literal;
	return std::move(script);
}

JobScheduleInfo PEGTransformerFactory::TransformJobEvery(PEGTransformer &transformer,
                                                         std::unique_ptr<ParsedExpression> job_interval,
                                                         std::optional<std::unique_ptr<ParsedExpression>> job_offset,
                                                         std::optional<std::unique_ptr<ParsedExpression>> job_randomize,
                                                         const std::optional<bool> &job_concurrent) {
	JobScheduleInfo result;
	result.kind = JobScheduleKind::EVERY;
	result.interval = std::move(job_interval);
	if (job_offset) {
		result.offset = std::move(*job_offset);
	}
	if (job_randomize) {
		result.randomize = std::move(*job_randomize);
	}
	result.concurrent = job_concurrent && *job_concurrent;
	return result;
}

JobScheduleInfo PEGTransformerFactory::TransformJobAfter(PEGTransformer &transformer,
                                                         std::unique_ptr<ParsedExpression> job_interval,
                                                         std::optional<std::unique_ptr<ParsedExpression>> job_randomize) {
	JobScheduleInfo result;
	result.kind = JobScheduleKind::AFTER;
	result.interval = std::move(job_interval);
	if (job_randomize) {
		result.randomize = std::move(*job_randomize);
	}
	return result;
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformJobIntervalShort(PEGTransformer &transformer,
                                                 std::vector<std::unique_ptr<ParsedExpression>> job_interval_unit) {
	auto result = std::move(job_interval_unit[0]);
	transformer.AddDepth(job_interval_unit.size() - 1);
	for (idx_t i = 1; i < job_interval_unit.size(); i++) {
		std::vector<std::unique_ptr<ParsedExpression>> children;
		children.push_back(std::move(result));
		children.push_back(std::move(job_interval_unit[i]));
		auto sum = std::make_unique<FunctionExpression>(Identifier("+"), std::move(children));
		sum->IsOperatorMutable() = true;
		result = std::move(sum);
	}
	return result;
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformJobIntervalUnit(
    PEGTransformer &transformer, std::unique_ptr<ParsedExpression> number_literal, const DatePartSpecifier &interval) {
	return TransformIntervalLiteral(transformer, std::move(number_literal), interval);
}

bool PEGTransformerFactory::TransformJobConcurrent(PEGTransformer &transformer) {
	return true;
}

bool PEGTransformerFactory::TransformJobSuspended(PEGTransformer &transformer) {
	return true;
}

} // namespace duckdb
