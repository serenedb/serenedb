#include "iresearch/parser/parsed_data/vacuum_info.hpp"

#include <absl/strings/str_cat.h>
#include <magic_enum/magic_enum.hpp>
#include "iresearch/parser/keyword_helper.hpp"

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
	string result = "";
	result += "VACUUM";
	if (options.maintenance != VacuumMaintenance::NONE) {
		result += " (" + StringUtil::Upper(VacuumMaintenanceOption(options.maintenance, options.scope)) + ")";
	}
	if (options.analyze) {
		result += " ANALYZE";
	}
	if (ref) {
		result += " " + ref->ToString();
		if (!columns.empty()) {
			vector<string> names;
			for (auto &column : columns) {
				names.push_back(SQLIdentifier::ToString(column));
			}
			result += "(" + StringUtil::Join(names, ", ") + ")";
		}
	}
	result += ";";
	return result;
}

} // namespace duckdb
