#include "iresearch/parser/parsed_data/vacuum_info.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <magic_enum/magic_enum.hpp>
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/common/string_util.hpp"

namespace duckdb {

string VacuumMaintenanceOption(VacuumMaintenance maintenance, VacuumScope scope) {
	return StringUtil::Lower(absl::StrCat(magic_enum::enum_name(maintenance), "_", magic_enum::enum_name(scope)));
}

VacuumInfo::VacuumInfo(VacuumOptions options) : ParseInfo(TYPE), options(options), has_table(false) {
}

unique_ptr<VacuumInfo> VacuumInfo::Copy() {
	auto result = make_uniq<VacuumInfo>(options);
	result->has_table = has_table;
	if (has_table) {
		result->ref = ref->Copy();
	}
	result->columns = columns;
	return result;
}

string VacuumInfo::ToString() const {
	const bool has_option = options.maintenance != VacuumMaintenance::NONE;
	const bool has_columns = ref && !columns.empty();
	string names;
	if (has_columns) {
		names = absl::StrJoin(columns, ", ", SQLIdentifierFormatter());
	}
	return absl::StrCat(
	    "VACUUM", has_option ? " (" : "",
	    has_option ? StringUtil::Upper(VacuumMaintenanceOption(options.maintenance, options.scope)) : string(),
	    has_option ? ")" : "", options.analyze ? " ANALYZE" : "", ref ? " " : "", ref ? ref->ToString() : string(),
	    has_columns ? "(" : "", names, has_columns ? ")" : "", ";");
}

} // namespace duckdb
