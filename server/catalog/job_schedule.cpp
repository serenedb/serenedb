#include "iresearch/catalog/job_schedule.hpp"

#include <absl/strings/str_cat.h>
#include <magic_enum/magic_enum.hpp>

namespace duckdb {

std::string JobSchedule::ToString() const {
	const bool has_offset = offset.GetValue<interval_t>() != interval_t();
	const bool has_randomize = randomize.GetValue<interval_t>() != interval_t();
	return absl::StrCat(magic_enum::enum_name(kind), " INTERVAL '", interval.ToString(), "'",
	                    has_offset ? " OFFSET INTERVAL '" : "", has_offset ? offset.ToString() : std::string(),
	                    has_offset ? "'" : "", has_randomize ? " RANDOMIZE FOR INTERVAL '" : "",
	                    has_randomize ? randomize.ToString() : std::string(), has_randomize ? "'" : "",
	                    concurrent ? " CONCURRENT" : "");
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
