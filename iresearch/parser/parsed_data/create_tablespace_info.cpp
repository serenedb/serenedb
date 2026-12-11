#include "iresearch/parser/parsed_data/create_tablespace_info.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/sql_identifier.hpp"

namespace duckdb {

CreateTablespaceInfo::CreateTablespaceInfo() : CreateInfo(CatalogType::TABLESPACE_ENTRY, Identifier::InvalidSchema()) {
}

unique_ptr<CreateInfo> CreateTablespaceInfo::Copy() const {
	auto result = make_uniq<CreateTablespaceInfo>();
	CopyProperties(*result);
	result->location = location;
	result->owner = owner;
	return std::move(result);
}

string CreateTablespaceInfo::ToString() const {
	auto result = absl::StrCat("CREATE TABLESPACE ", SQLIdentifier::ToString(GetQualifiedName().Name()));
	if (!owner.empty()) {
		absl::StrAppend(&result, " OWNER ", owner.ToString());
	}
	absl::StrAppend(&result, " LOCATION ", SQLString::ToString(location), ";");
	return result;
}

} // namespace duckdb
