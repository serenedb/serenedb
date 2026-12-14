#include "iresearch/parser/parsed_data/vacuum_info.hpp"
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include "iresearch/common/sql_identifier.hpp"

namespace duckdb {

VacuumInfo::VacuumInfo(VacuumOptions options) : ParseInfo(TYPE), options(options), has_table(false) {
}

std::unique_ptr<VacuumInfo> VacuumInfo::Copy() {
	auto result = std::make_unique<VacuumInfo>(options);
	result->has_table = has_table;
	if (has_table) {
		result->ref = ref->Copy();
	}
	result->columns = columns;
	return result;
}

std::string VacuumInfo::ToString() const {
	const bool has_columns = ref && !columns.empty();
	std::string names;
	if (has_columns) {
		names = absl::StrJoin(columns, ", ", SQLIdentifierFormatter());
	}
	return absl::StrCat("VACUUM", options.analyze ? " ANALYZE" : "", ref ? " " : "", ref ? ref->ToString() : std::string(),
	                    has_columns ? "(" : "", names, has_columns ? ")" : "", ";");
}

} // namespace duckdb
