#include "iresearch/parser/parsed_data/connect_info.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/sql_identifier.hpp"

#include "iresearch/common/string_util.hpp"

namespace duckdb {

unique_ptr<ConnectInfo> ConnectInfo::Copy() const {
	auto result = make_uniq<ConnectInfo>();
	result->name = name;
	result->target_is_local = target_is_local;
	result->name_is_string_literal = name_is_string_literal;
	for (auto &entry : parsed_options) {
		result->parsed_options[entry.first] = entry.second->Copy();
	}
	result->options = options;
	if (external_resource) {
		result->external_resource = external_resource->Copy();
	}
	return result;
}

string ConnectInfo::ToString() const {
	if (external_resource) {
		// Only the borrow form can carry connect options; provisioning gives its one list to the recipe.
		return absl::StrCat("CONNECT TO ", external_resource->ToString(), RenderOptionList(parsed_options, options),
		                    ";");
	}
	if (target_is_local) {
		return "CONNECT LOCAL;";
	}
	if (name.empty()) {
		return "CONNECT;";
	}
	return absl::StrCat("CONNECT ",
	                    name_is_string_literal ? SQLString::ToString(name.GetIdentifierName())
	                                           : SQLIdentifier::ToString(name),
	                    RenderOptionList(parsed_options, options), ";");
}

} // namespace duckdb
