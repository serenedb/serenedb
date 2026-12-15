#include "iresearch/parser/parsed_data/alter_job_info.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/parser/parsed_data/create_job_info.hpp"

namespace duckdb {

std::unique_ptr<AlterInfo> AlterJobInfo::Copy() const {
	auto result = std::make_unique<AlterJobInfo>(alter_job_type, GetAlterEntryData());
	result->schedule = schedule;
	result->parsed_schedule = parsed_schedule ? parsed_schedule->Copy() : nullptr;
	result->new_name = new_name;
	return std::move(result);
}

std::string AlterJobInfo::ToString() const {
	const auto [action, argument] = [&]() -> std::pair<std::string_view, std::string> {
		switch (alter_job_type) {
		case AlterJobType::SUSPEND:
			return {" SUSPEND", ""};
		case AlterJobType::RESUME:
			return {" RESUME", ""};
		case AlterJobType::SET_SCHEDULE:
			return {" SET SCHEDULE ", CreateJobInfo::ScheduleToString(schedule, parsed_schedule)};
		case AlterJobType::RENAME:
			return {" RENAME TO ", SQLIdentifier::ToString(new_name)};
		}
	}();
	return absl::StrCat("ALTER JOB ", GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA),
	                    action, argument, ";");
}

} // namespace duckdb
