#include "iresearch/parser/parsed_data/create_tablespace_info.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/sql_identifier.hpp"

namespace duckdb {

CreateTablespaceInfo::CreateTablespaceInfo() : CreateInfo(CatalogType::TABLESPACE_ENTRY, Identifier::InvalidSchema()) {
}

std::unique_ptr<CreateInfo> CreateTablespaceInfo::Copy() const {
	auto result = std::make_unique<CreateTablespaceInfo>();
	CopyProperties(*result);
	result->location = location;
	result->owner = owner;
	return std::move(result);
}

std::string CreateTablespaceInfo::ToString() const {
	return absl::StrCat("CREATE TABLESPACE ", SQLIdentifier::ToString(GetQualifiedName().Name()),
	                    owner.empty() ? "" : " OWNER ", owner.empty() ? std::string() : owner.ToString(), " LOCATION ",
	                    SQLString::ToString(location), ";");
}

} // namespace duckdb
