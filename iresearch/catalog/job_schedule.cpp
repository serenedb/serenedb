#include "iresearch/catalog/job_schedule.hpp"

#include <absl/strings/str_cat.h>
#include <magic_enum/magic_enum.hpp>

namespace duckdb {

string JobSchedule::ToString() const {
	auto result = absl::StrCat(magic_enum::enum_name(kind), " INTERVAL '", interval.ToString(), "'");
	if (offset.GetValue<interval_t>() != interval_t()) {
		absl::StrAppend(&result, " OFFSET INTERVAL '", offset.ToString(), "'");
	}
	if (randomize.GetValue<interval_t>() != interval_t()) {
		absl::StrAppend(&result, " RANDOMIZE FOR INTERVAL '", randomize.ToString(), "'");
	}
	if (concurrent) {
		result += " CONCURRENT";
	}
	return result;
}

static bool SameInterval(const Value &left, const Value &right) {
	auto lhs = left.GetValue<interval_t>();
	auto rhs = right.GetValue<interval_t>();
	return lhs.months == rhs.months && lhs.days == rhs.days && lhs.micros == rhs.micros;
}

bool JobSchedule::operator==(const JobSchedule &rhs) const {
	return kind == rhs.kind && SameInterval(interval, rhs.interval) && SameInterval(offset, rhs.offset) &&
	       SameInterval(randomize, rhs.randomize) && concurrent == rhs.concurrent;
}

} // namespace duckdb
