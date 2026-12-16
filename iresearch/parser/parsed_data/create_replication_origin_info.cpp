#include "iresearch/parser/parsed_data/create_replication_origin_info.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/sql_identifier.hpp"

namespace duckdb {

CreateReplicationOriginInfo::CreateReplicationOriginInfo()
    : CreateInfo(CatalogType::REPLICATION_ORIGIN_ENTRY, Identifier::InvalidSchema()) {
}

std::unique_ptr<CreateInfo> CreateReplicationOriginInfo::Copy() const {
	auto result = std::make_unique<CreateReplicationOriginInfo>();
	CopyProperties(*result);
	result->remote_lsn = remote_lsn;
	return std::move(result);
}

std::string CreateReplicationOriginInfo::ToString() const {
	return absl::StrCat("SELECT pg_replication_origin_create(",
	                    SQLString::ToString(GetQualifiedName().Name().GetIdentifierName()), ");");
}

} // namespace duckdb
