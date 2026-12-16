//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/alter_job_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/job_schedule.hpp"
#include "iresearch/parser/parsed_data/alter_info.hpp"
#include "iresearch/parser/parsed_data/job_schedule_info.hpp"

namespace duckdb {

struct AlterJobInfo : public AlterInfo {
	AlterJobInfo(AlterJobType alter_job_type_p, AlterEntryData data)
	    : AlterInfo(AlterType::ALTER_JOB, std::move(data.qualified_name), data.if_not_found),
	      alter_job_type(alter_job_type_p) {
	}
	~AlterJobInfo() override = default;

	AlterJobType alter_job_type;
	JobSchedule schedule;
	std::unique_ptr<JobScheduleInfo> parsed_schedule;
	Identifier new_name;

public:
	CatalogType GetCatalogType() const override {
		return CatalogType::JOB_ENTRY;
	}
	optional_ptr<const Identifier> GetNewName() const override {
		return alter_job_type == AlterJobType::RENAME ? &new_name : nullptr;
	}
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterInfo> Deserialize(Deserializer &deserializer);

private:
	AlterJobInfo() : AlterInfo(AlterType::ALTER_JOB), alter_job_type(AlterJobType::SUSPEND) {
	}
};

} // namespace duckdb
