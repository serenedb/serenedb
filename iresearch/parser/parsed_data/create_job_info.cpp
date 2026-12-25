#include "iresearch/parser/parsed_data/create_job_info.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <magic_enum/magic_enum.hpp>
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/parser/parser.hpp"

namespace duckdb {

bool CreateJobInfo::IsScript(const std::vector<std::unique_ptr<SQLStatement>> &body) {
	return body.size() != 1 || body[0]->type == StatementType::MULTI_STATEMENT;
}

std::string CreateJobInfo::BodyToString(const std::vector<std::unique_ptr<SQLStatement>> &body) {
	if (!IsScript(body)) {
		return body[0]->ToString();
	}
	return absl::StrJoin(body, "", [](std::string *out, const std::unique_ptr<SQLStatement> &statement) {
		D_ASSERT(!statement->query.empty());
		absl::StrAppend(out, statement->query);
	});
}

std::vector<std::unique_ptr<SQLStatement>> CreateJobInfo::CopyBody(const std::vector<std::unique_ptr<SQLStatement>> &body) {
	std::vector<std::unique_ptr<SQLStatement>> result;
	result.reserve(body.size());
	for (auto &statement : body) {
		result.push_back(statement->Copy());
	}
	return result;
}

void CreateJobInfo::SetBody(std::string_view sql) {
	auto parser = Parser::GetBuiltinParser();
	parser.ParseQuery(sql);
	body = std::move(parser.statements);
}

std::unique_ptr<CreateInfo> CreateJobInfo::Copy() const {
	auto result = std::make_unique<CreateJobInfo>();
	CopyProperties(*result);
	result->schedule = schedule;
	result->suspended = suspended;
	result->body = CopyBody(body);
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
	auto body_sql = BodyToString(body);
	if (IsScript(body)) {
		body_sql = SQLString::ToString(body_sql);
	}
	return absl::StrCat("CREATE", on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT ? " OR REPLACE" : "",
	                    temporary ? " TEMPORARY" : "", " JOB ",
	                    on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT ? "IF NOT EXISTS " : "",
	                    QualifiedNameToString(), " ", ScheduleToString(schedule, parsed_schedule),
	                    suspended ? " SUSPENDED" : "", " AS ", body_sql, ";");
}

} // namespace duckdb
