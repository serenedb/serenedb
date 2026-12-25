#pragma once
#include "iresearch/common/enums/job_schedule_kind.hpp"
#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {
struct JobScheduleInfo {
	JobScheduleKind kind;
	bool concurrent = false;
	std::unique_ptr<ParsedExpression> interval;
	std::unique_ptr<ParsedExpression> offset;
	std::unique_ptr<ParsedExpression> randomize;

	std::unique_ptr<JobScheduleInfo> Copy() const {
		auto result = std::make_unique<JobScheduleInfo>();
		result->kind = kind;
		result->interval = interval ? interval->Copy() : nullptr;
		result->offset = offset ? offset->Copy() : nullptr;
		result->randomize = randomize ? randomize->Copy() : nullptr;
		result->concurrent = concurrent;
		return result;
	}
};
} // namespace duckdb
