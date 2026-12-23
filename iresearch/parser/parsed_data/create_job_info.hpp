//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/create_job_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <absl/synchronization/mutex.h>

#include "iresearch/catalog/job_schedule.hpp"
#include "iresearch/parser/parsed_data/create_info.hpp"
#include "iresearch/parser/parsed_data/job_schedule_info.hpp"
#include "iresearch/parser/parser_options.hpp"
#include "iresearch/parser/sql_statement.hpp"

namespace duckdb {

class JobBody {
public:
	JobBody(std::string sql_p, const ParserOptions &options_p) : sql(std::move(sql_p)), options(options_p) {
	}

	const std::string &Sql() const {
		return sql;
	}
	const ParserOptions &Options() const {
		return options;
	}
	std::vector<std::unique_ptr<SQLStatement>> CopyStatements() const;

private:
	const std::string sql;
	const ParserOptions options;
	mutable absl::Mutex mutex;
	mutable std::vector<std::unique_ptr<SQLStatement>> statements ABSL_GUARDED_BY(mutex);
};

struct CreateJobInfo : public CreateInfo {
	CreateJobInfo() : CreateInfo(CatalogType::JOB_ENTRY) {
	}

	void SetBody(std::string sql, IdentifierCaseMode identifier_case_mode, bool integer_division);

	JobSchedule schedule;
	bool suspended = false;
	std::shared_ptr<const JobBody> body;
	std::unique_ptr<JobScheduleInfo> parsed_schedule;

public:
	DUCKDB_API void Serialize(Serializer &serializer) const override;
	DUCKDB_API static std::unique_ptr<CreateInfo> Deserialize(Deserializer &deserializer);

	std::unique_ptr<CreateInfo> Copy() const override;
	std::string ToString() const override;

	static std::string ScheduleToString(const JobSchedule &schedule, const std::unique_ptr<JobScheduleInfo> &parsed_schedule);
};

} // namespace duckdb
