#include "iresearch/parser/parsed_data/create_info.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/parser/parsed_data/create_index_info.hpp"
#include "iresearch/parser/parsed_data/alter_info.hpp"
#include "iresearch/parser/parsed_data/create_macro_info.hpp"

namespace duckdb {

void CreateInfo::CopyProperties(CreateInfo &other) const {
	other.type = type;
	other.SetQualifiedName(GetQualifiedName());
	other.on_conflict = on_conflict;
	other.temporary = temporary;
	other.internal = internal;
	other.extension_name = extension_name;
	other.sql = sql;
	other.dependencies = dependencies;
	other.comment = comment;
	other.tags = tags;
	other.permissions = permissions;
	other.tablespace = tablespace;
	other.tablespace_oid = tablespace_oid;
}

std::unique_ptr<AlterInfo> CreateInfo::GetAlterInfo() const {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("GetAlterInfo not implemented for this type"));
}

void CreateInfo::StripCatalogQualification() {
	qualified_name.StripCatalog();
}

std::string CreateInfo::QualifiedNameToString() const {
	if (!temporary) {
		return qualified_name.ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA);
	}
	// for temporary entries the catalog is implied, so it is omitted from the rendered name
	auto name = qualified_name;
	name.StripCatalog();
	return name.ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA);
}

std::string CreateInfo::GetCreatePrefix(std::string_view entry) const {
	return absl::StrCat("CREATE", on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT ? " OR REPLACE" : "",
	                    temporary ? " TEMP" : "", " ", entry, " ",
	                    on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT ? " IF NOT EXISTS " : "");
}

} // namespace duckdb
