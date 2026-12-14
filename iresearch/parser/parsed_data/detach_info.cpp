#include "iresearch/parser/parsed_data/detach_info.hpp"
#include <absl/strings/str_cat.h>
#include "iresearch/common/sql_identifier.hpp"

namespace duckdb {

DetachInfo::DetachInfo() : ParseInfo(TYPE) {
}

std::unique_ptr<DetachInfo> DetachInfo::Copy() const {
	auto result = std::make_unique<DetachInfo>();
	result->name = name;
	result->if_not_found = if_not_found;
	return result;
}

std::string DetachInfo::ToString() const {
	return absl::StrCat("DETACH DATABASE", if_not_found == OnEntryNotFound::RETURN_NULL ? " IF EXISTS" : "", " ",
	                    SQLIdentifier::ToString(name), ";");
}

} // namespace duckdb
