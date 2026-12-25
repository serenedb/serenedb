#include "iresearch/parser/parsed_data/alter_database_info.hpp"
#include <absl/strings/str_cat.h>
#include "iresearch/common/serializer/serializer.hpp"

namespace duckdb {

AlterDatabaseInfo::AlterDatabaseInfo(AlterDatabaseType alter_database_type)
    : AlterInfo(AlterType::ALTER_DATABASE, QualifiedName(), OnEntryNotFound::THROW_EXCEPTION),
      alter_database_type(alter_database_type) {
}

AlterDatabaseInfo::AlterDatabaseInfo(AlterDatabaseType alter_database_type, Identifier catalog_p,
                                     OnEntryNotFound if_not_found)
    : AlterInfo(AlterType::ALTER_DATABASE, QualifiedName(std::move(catalog_p), Identifier(), Identifier()),
                if_not_found),
      alter_database_type(alter_database_type) {
}

AlterDatabaseInfo::~AlterDatabaseInfo() = default;

CatalogType AlterDatabaseInfo::GetCatalogType() const {
	return CatalogType::DATABASE_ENTRY;
}

RenameDatabaseInfo::RenameDatabaseInfo() : AlterDatabaseInfo(AlterDatabaseType::RENAME_DATABASE) {
}

RenameDatabaseInfo::RenameDatabaseInfo(Identifier catalog_p, Identifier new_name_p, OnEntryNotFound if_not_found)
    : AlterDatabaseInfo(AlterDatabaseType::RENAME_DATABASE, std::move(catalog_p), if_not_found),
      new_name(std::move(new_name_p)) {
}

std::unique_ptr<AlterInfo> RenameDatabaseInfo::Copy() const {
	return std::make_unique<RenameDatabaseInfo>(GetQualifiedName().Catalog(), new_name, if_not_found);
}

std::string RenameDatabaseInfo::ToString() const {
	return absl::StrCat("ALTER DATABASE ", if_not_found == OnEntryNotFound::RETURN_NULL ? "IF EXISTS " : "",
	                    SQLIdentifier::ToString(GetQualifiedName().Catalog()), " SET ALIAS TO ",
	                    SQLIdentifier::ToString(new_name));
}

} // namespace duckdb
