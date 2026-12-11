#include "iresearch/parser/parsed_data/pragma_info.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include "iresearch/parser/keyword_helper.hpp"

namespace duckdb {

unique_ptr<PragmaInfo> PragmaInfo::Copy() const {
	auto result = make_uniq<PragmaInfo>();
	result->name = name;
	for (auto &param : parameters) {
		result->parameters.push_back(param->Copy());
	}
	for (auto &entry : named_parameters) {
		result->named_parameters.insert(make_pair(entry.first, entry.second->Copy()));
	}
	return result;
}

string PragmaInfo::ToString() const {
	// FIXME: Can pragma's live in different catalog/schemas ?
	auto result = absl::StrCat("PRAGMA ", SQLIdentifier::ToString(name));
	if (!parameters.empty() || !named_parameters.empty()) {
		vector<string> named;
		for (auto &entry : named_parameters) {
			named.push_back(absl::StrCat(SQLIdentifier::ToString(entry.first), " = ", entry.second->ToString()));
		}
		absl::c_sort(named);
		result += "(";
		std::string_view separator;
		for (auto &param : parameters) {
			absl::StrAppend(&result, separator, param->ToString());
			separator = ", ";
		}
		for (auto &entry : named) {
			absl::StrAppend(&result, separator, entry);
			separator = ", ";
		}
		result += ")";
	}
	result += ";";
	return result;
}

} // namespace duckdb
