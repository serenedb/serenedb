//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/create_job_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/job_schedule.hpp"
#include "iresearch/parser/parsed_data/create_info.hpp"
#include "iresearch/parser/parsed_data/job_schedule_info.hpp"
#include "iresearch/parser/sql_statement.hpp"

namespace duckdb {

struct CreateJobInfo : public CreateInfo {
	CreateJobInfo() : CreateInfo(CatalogType::JOB_ENTRY) {
	}

	static bool IsScript(const std::vector<std::unique_ptr<SQLStatement>> &body);
	static std::string BodyToString(const std::vector<std::unique_ptr<SQLStatement>> &body);
	static std::vector<std::unique_ptr<SQLStatement>> CopyBody(const std::vector<std::unique_ptr<SQLStatement>> &body);
	void SetBody(std::string_view sql);

	JobSchedule schedule;
	bool suspended = false;
	std::vector<std::unique_ptr<SQLStatement>> body;
	std::unique_ptr<JobScheduleInfo> parsed_schedule;

public:
	DUCKDB_API void Serialize(Serializer &serializer) const override;
	DUCKDB_API static std::unique_ptr<CreateInfo> Deserialize(Deserializer &deserializer);

	std::unique_ptr<CreateInfo> Copy() const override;
	std::string ToString() const override;

	static std::string ScheduleToString(const JobSchedule &schedule, const std::unique_ptr<JobScheduleInfo> &parsed_schedule);
};

} // namespace duckdb
