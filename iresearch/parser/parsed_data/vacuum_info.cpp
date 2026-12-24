#include "iresearch/parser/parsed_data/vacuum_info.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <magic_enum/magic_enum.hpp>
#include "iresearch/common/sql_identifier.hpp"

namespace duckdb {

std::string VacuumMaintenanceOption(VacuumMaintenance maintenance, VacuumScope scope) {
	return absl::AsciiStrToLower(absl::StrCat(magic_enum::enum_name(maintenance), "_", magic_enum::enum_name(scope)));
}

VacuumInfo::VacuumInfo(VacuumOptions options) : ParseInfo(TYPE), has_table(false), options(options) {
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
	const bool has_option = options.maintenance != VacuumMaintenance::NONE;
	const bool has_columns = ref && !columns.empty();
	std::string names;
	if (has_columns) {
		names = absl::StrJoin(columns, ", ", SQLIdentifierFormatter());
	}
	return absl::StrCat(
	    "VACUUM", has_option ? " (" : "",
	    has_option ? absl::AsciiStrToUpper(VacuumMaintenanceOption(options.maintenance, options.scope)) : std::string(),
	    has_option ? ")" : "", options.analyze ? " ANALYZE" : "", ref ? " " : "", ref ? ref->ToString() : std::string(),
	    has_columns ? "(" : "", names, has_columns ? ")" : "", ";");
}

} // namespace duckdb
