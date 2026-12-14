#include "iresearch/parser/parsed_data/create_foreign_server_info.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/sql_identifier.hpp"

namespace duckdb {

CreateForeignServerInfo::CreateForeignServerInfo()
    : CreateInfo(CatalogType::FOREIGN_SERVER_ENTRY, Identifier::InvalidSchema()) {
}

unique_ptr<CreateInfo> CreateForeignServerInfo::Copy() const {
	auto result = make_uniq<CreateForeignServerInfo>();
	CopyProperties(*result);
	result->server_type = server_type;
	result->version = version;
	result->fdw_name = fdw_name;
	result->options = options;
	return std::move(result);
}

string CreateForeignServerInfo::ToString() const {
	return absl::StrCat("CREATE SERVER ", SQLIdentifier::ToString(GetQualifiedName().Name()), ";");
}

} // namespace duckdb
