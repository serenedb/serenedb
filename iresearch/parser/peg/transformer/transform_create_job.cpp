#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/parsed_data/create_job_info.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/parser/statement/explain_statement.hpp"

namespace duckdb {
namespace {

void CheckOnlyStatement(const SQLStatement &body) {
	const bool explained = body.type == StatementType::EXPLAIN_STATEMENT;
	auto &statement = explained ? *body.Cast<ExplainStatement>().stmt : body;
	if (statement.type == StatementType::TRANSACTION_STATEMENT) {
		throw ParserException("CREATE JOB body cannot be a transaction statement");
	}
	if (explained && statement.type == StatementType::MULTI_STATEMENT) {
		throw ParserException("CREATE JOB body cannot be a statement that runs as several statements");
	}
}

} // namespace

std::unique_ptr<CreateStatement>
PEGTransformerFactory::TransformCreateJobStmt(PEGTransformer &transformer, const std::optional<bool> &if_not_exists,
                                              const QualifiedName &qualified_name, JobScheduleInfo job_schedule,
                                              const std::optional<bool> &job_suspended, std::string job_body) {
	if (transformer.ParamCount() > 0) {
		throw ParserException("CREATE JOB cannot have parameters");
	}
	auto result = std::make_unique<CreateStatement>();
	auto info = std::make_unique<CreateJobInfo>();
	info->SetBody(std::move(job_body), transformer.options.identifier_case_mode, transformer.options.integer_division);
	info->SetQualifiedName(qualified_name);
	info->on_conflict = if_not_exists ? OnCreateConflict::IGNORE_ON_CONFLICT : OnCreateConflict::ERROR_ON_CONFLICT;
	info->parsed_schedule = std::make_unique<JobScheduleInfo>(std::move(job_schedule));
	info->suspended = job_suspended && *job_suspended;
	result->info = std::move(info);
	return result;
}

std::string PEGTransformerFactory::TransformJobScript(PEGTransformer &transformer, const std::string &string_literal) {
	Parser parser(transformer.options);
	parser.ParseQuery(string_literal);
	if (parser.statements.empty()) {
		throw ParserException("CREATE JOB body cannot be empty");
	}
	for (auto &statement : parser.statements) {
		if (!statement->named_param_map.empty()) {
			throw ParserException("CREATE JOB cannot have parameters");
		}
	}
	if (parser.statements.size() == 1) {
		CheckOnlyStatement(*parser.statements[0]);
	}
	return string_literal;
}

std::string PEGTransformerFactory::TransformJobStatement(PEGTransformer &transformer,
                                                         std::unique_ptr<SQLStatement> statement, optional_idx offset) {
	CheckOnlyStatement(*statement);
	transformer.pivot_entries.clear();
	return std::string(transformer.SourceFrom(offset.GetIndex()));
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
