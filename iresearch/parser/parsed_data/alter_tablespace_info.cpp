#include "iresearch/parser/parsed_data/alter_tablespace_info.hpp"

#include "iresearch/common/sql_identifier.hpp"

namespace duckdb {

std::unique_ptr<AlterInfo> AlterTablespaceInfo::Copy() const {
	return std::make_unique<AlterTablespaceInfo>(GetAlterEntryData(), new_name);
}

std::string AlterTablespaceInfo::ToString() const {
	return RenameEntryToString(GetCatalogType(), SQLIdentifier::ToString(GetQualifiedName().Name()), if_not_found,
	                           new_name);
}

} // namespace duckdb
