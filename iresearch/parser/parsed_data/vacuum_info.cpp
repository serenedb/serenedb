#include "iresearch/parser/parsed_data/vacuum_info.hpp"
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include "iresearch/parser/keyword_helper.hpp"

namespace duckdb {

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
	const bool has_columns = ref && !columns.empty();
	string names;
	if (has_columns) {
		names = absl::StrJoin(columns, ", ", [](string *out, const Identifier &column) {
			absl::StrAppend(out, SQLIdentifier::ToString(column));
		});
	}
	return absl::StrCat("VACUUM", options.analyze ? " ANALYZE" : "", ref ? " " : "", ref ? ref->ToString() : string(),
	                    has_columns ? "(" : "", names, has_columns ? ")" : "", ";");
}

} // namespace duckdb
