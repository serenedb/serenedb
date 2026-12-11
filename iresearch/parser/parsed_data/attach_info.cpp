#include "iresearch/parser/parsed_data/attach_info.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/parser/keyword_helper.hpp"
#include "iresearch/main/config.hpp"

namespace duckdb {

unique_ptr<AttachInfo> AttachInfo::Copy() const {
	auto result = make_uniq<AttachInfo>();
	result->name = name;
	result->path = path;
	if (parsed_path) {
		result->parsed_path = parsed_path->Copy();
	}
	result->options = options;
	for (auto &entry : parsed_options) {
		result->parsed_options[entry.first] = entry.second->Copy();
	}
	result->on_conflict = on_conflict;
	if (external_resource) {
		result->external_resource = external_resource->Copy();
	}
	return result;
}

string AttachInfo::ToString() const {
	// `ATTACH TO [NEW TEMPORARY] EXTERNAL RESOURCE <resource> [(create opts)] AS name [(attach opts)]`
	const bool has_name = !name.empty();
	if (external_resource) {
		// No IF NOT EXISTS / OR REPLACE: AttachToExternalResource has no slot for either, so rendering
		// one would produce SQL that cannot be parsed back.
		return absl::StrCat("ATTACH TO ", external_resource->ToString(), has_name ? " AS " : "",
		                    has_name ? SQLIdentifier::ToString(name) : string(),
		                    RenderOptionList(parsed_options, options), ";");
	}
	return absl::StrCat("ATTACH",
	                    on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT    ? " IF NOT EXISTS"
	                    : on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT ? " OR REPLACE"
	                                                                           : "",
	                    " DATABASE ", parsed_path ? parsed_path->ToString() : SQLString::ToString(path),
	                    has_name ? " AS " : "", has_name ? SQLIdentifier::ToString(name) : string(),
	                    RenderOptionList(parsed_options, options), ";");
}

} // namespace duckdb
