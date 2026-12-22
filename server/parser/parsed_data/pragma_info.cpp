#include "iresearch/parser/parsed_data/pragma_info.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/common/sql_identifier.hpp"

namespace duckdb {

std::unique_ptr<PragmaInfo> PragmaInfo::Copy() const {
	auto result = std::make_unique<PragmaInfo>();
	result->name = name;
	for (auto &param : parameters) {
		result->parameters.push_back(param->Copy());
	}
	for (auto &entry : named_parameters) {
		result->named_parameters.insert(std::make_pair(entry.first, entry.second->Copy()));
	}
	return result;
}

std::string PragmaInfo::ToString() const {
	std::vector<std::string> named;
	named.reserve(named_parameters.size());
	for (auto &entry : named_parameters) {
		named.push_back(absl::StrCat(SQLIdentifier::ToString(entry.first), " = ", entry.second->ToString()));
	}
	absl::c_sort(named);
	auto positional = absl::StrJoin(parameters, ", ", ToStringFormatter());
	const bool has_parameters = !parameters.empty() || !named.empty();
	// FIXME: Can pragma's live in different catalog/schemas ?
	return absl::StrCat("PRAGMA ", SQLIdentifier::ToString(name), has_parameters ? "(" : "", positional,
	                    !parameters.empty() && !named.empty() ? ", " : "", absl::StrJoin(named, ", "),
	                    has_parameters ? ")" : "", ";");
}

} // namespace duckdb
