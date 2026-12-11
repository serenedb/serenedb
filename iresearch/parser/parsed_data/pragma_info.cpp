#include "iresearch/parser/parsed_data/pragma_info.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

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
	vector<string> named;
	named.reserve(named_parameters.size());
	for (auto &entry : named_parameters) {
		named.push_back(absl::StrCat(SQLIdentifier::ToString(entry.first), " = ", entry.second->ToString()));
	}
	absl::c_sort(named);
	auto positional = absl::StrJoin(parameters, ", ", [](string *out, const unique_ptr<ParsedExpression> &param) {
		absl::StrAppend(out, param->ToString());
	});
	const bool has_parameters = !parameters.empty() || !named.empty();
	// FIXME: Can pragma's live in different catalog/schemas ?
	return absl::StrCat("PRAGMA ", SQLIdentifier::ToString(name), has_parameters ? "(" : "", positional,
	                    !parameters.empty() && !named.empty() ? ", " : "", absl::StrJoin(named, ", "),
	                    has_parameters ? ")" : "", ";");
}

} // namespace duckdb
