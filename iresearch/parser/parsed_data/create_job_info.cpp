#include "iresearch/parser/parsed_data/create_job_info.hpp"

#include <absl/strings/str_cat.h>
#include <magic_enum/magic_enum.hpp>
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/parser/parser.hpp"

namespace duckdb {

std::vector<std::unique_ptr<SQLStatement>> JobBody::CopyStatements() const {
	absl::MutexLock lock(&mutex);
	if (statements.empty()) {
		Parser parser(options);
		parser.ParseQuery(sql);
		statements = std::move(parser.statements);
	}
	std::vector<std::unique_ptr<SQLStatement>> copies;
	copies.reserve(statements.size());
	for (auto &statement : statements) {
		copies.push_back(statement->Copy());
	}
	return copies;
}

void CreateJobInfo::SetBody(std::string sql, IdentifierCaseMode identifier_case_mode, bool integer_division) {
	auto options = ParserOptions::Builtin();
	options.identifier_case_mode = identifier_case_mode;
	options.integer_division = integer_division;
	body = std::make_shared<const JobBody>(std::move(sql), options);
}

std::unique_ptr<CreateInfo> CreateJobInfo::Copy() const {
	auto result = std::make_unique<CreateJobInfo>();
	CopyProperties(*result);
	result->schedule = schedule;
	result->suspended = suspended;
	result->body = body;
	result->parsed_schedule = parsed_schedule ? parsed_schedule->Copy() : nullptr;
	return std::move(result);
}

std::string CreateJobInfo::ScheduleToString(const JobSchedule &schedule,
                                       const std::unique_ptr<JobScheduleInfo> &parsed_schedule) {
	if (!parsed_schedule) {
		return schedule.ToString();
	}
	auto &offset = parsed_schedule->offset;
	auto &randomize = parsed_schedule->randomize;
	return absl::StrCat(magic_enum::enum_name(parsed_schedule->kind), " (", parsed_schedule->interval->ToString(), ")",
	                    offset ? " OFFSET (" : "", offset ? offset->ToString() : std::string(), offset ? ")" : "",
	                    randomize ? " RANDOMIZE FOR (" : "", randomize ? randomize->ToString() : std::string(),
	                    randomize ? ")" : "", parsed_schedule->concurrent ? " CONCURRENT" : "");
}

std::string CreateJobInfo::ToString() const {
	return absl::StrCat("CREATE", on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT ? " OR REPLACE" : "",
	                    temporary ? " TEMPORARY" : "", " JOB ",
	                    on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT ? "IF NOT EXISTS " : "",
	                    QualifiedNameToString(), " ", ScheduleToString(schedule, parsed_schedule),
	                    suspended ? " SUSPENDED" : "", " AS ", SQLString::ToString(body->Sql()), ";");
}

} // namespace duckdb
