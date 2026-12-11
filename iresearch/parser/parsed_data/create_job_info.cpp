#include "iresearch/parser/parsed_data/create_job_info.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <magic_enum/magic_enum.hpp>
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/parser/parser.hpp"

namespace duckdb {

bool CreateJobInfo::IsScript(const vector<unique_ptr<SQLStatement>> &body) {
	return body.size() != 1 || body[0]->type == StatementType::MULTI_STATEMENT;
}

string CreateJobInfo::BodyToString(const vector<unique_ptr<SQLStatement>> &body) {
	if (!IsScript(body)) {
		return body[0]->ToString();
	}
	return absl::StrJoin(body, "", [](string *out, const unique_ptr<SQLStatement> &statement) {
		D_ASSERT(!statement->query.empty());
		absl::StrAppend(out, statement->query);
	});
}

vector<unique_ptr<SQLStatement>> CreateJobInfo::CopyBody(const vector<unique_ptr<SQLStatement>> &body) {
	vector<unique_ptr<SQLStatement>> result;
	result.reserve(body.size());
	for (auto &statement : body) {
		result.push_back(statement->Copy());
	}
	return result;
}

void CreateJobInfo::SetBody(const string &sql) {
	auto parser = Parser::GetBuiltinParser();
	parser.ParseQuery(sql);
	body = std::move(parser.statements);
}

unique_ptr<CreateInfo> CreateJobInfo::Copy() const {
	auto result = make_uniq<CreateJobInfo>();
	CopyProperties(*result);
	result->schedule = schedule;
	result->suspended = suspended;
	result->body = CopyBody(body);
	result->parsed_schedule = parsed_schedule ? parsed_schedule->Copy() : nullptr;
	return std::move(result);
}

string CreateJobInfo::ScheduleToString(const JobSchedule &schedule,
                                       const unique_ptr<JobScheduleInfo> &parsed_schedule) {
	if (!parsed_schedule) {
		return schedule.ToString();
	}
	auto result =
	    absl::StrCat(magic_enum::enum_name(parsed_schedule->kind), " (", parsed_schedule->interval->ToString(), ")");
	if (parsed_schedule->offset) {
		absl::StrAppend(&result, " OFFSET (", parsed_schedule->offset->ToString(), ")");
	}
	if (parsed_schedule->randomize) {
		absl::StrAppend(&result, " RANDOMIZE FOR (", parsed_schedule->randomize->ToString(), ")");
	}
	if (parsed_schedule->concurrent) {
		result += " CONCURRENT";
	}
	return result;
}

string CreateJobInfo::ToString() const {
	auto result = absl::StrCat("CREATE", on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT ? " OR REPLACE" : "",
	                           temporary ? " TEMPORARY" : "", " JOB ",
	                           on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT ? "IF NOT EXISTS " : "",
	                           QualifiedNameToString(), " ", ScheduleToString(schedule, parsed_schedule),
	                           suspended ? " SUSPENDED" : "", " AS ");
	auto body_sql = BodyToString(body);
	if (IsScript(body)) {
		absl::StrAppend(&result, SQLString::ToString(body_sql), ";");
	} else {
		absl::StrAppend(&result, body_sql, ";");
	}
	return result;
}

} // namespace duckdb
