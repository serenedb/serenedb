#include "iresearch/parser/parsed_data/alter_info.hpp"
#include "iresearch/catalog/dependency_list.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/constraints/unique_constraint.hpp"
#include "iresearch/common/sql_identifier.hpp"

namespace duckdb {

std::string RenameEntryToString(CatalogType entry_type, std::string_view target, OnEntryNotFound if_not_found,
                           const Identifier &new_name) {
	return absl::StrCat("ALTER ", ParseInfo::TypeToString(entry_type), " ",
	                    if_not_found == OnEntryNotFound::RETURN_NULL ? "IF EXISTS " : "", target, " RENAME TO ",
	                    SQLIdentifier::ToString(new_name), ";");
}

AlterInfo::AlterInfo(AlterType type, QualifiedName name_p, OnEntryNotFound if_not_found)
    : ParseInfo(TYPE), type(type), if_not_found(if_not_found), allow_internal(false),
      qualified_name(std::move(name_p)) {
}

AlterInfo::AlterInfo(AlterType type) : ParseInfo(TYPE), type(type) {
}

AlterInfo::~AlterInfo() = default;

AlterEntryData AlterInfo::GetAlterEntryData() const {
	return AlterEntryData(GetQualifiedName(), if_not_found);
}

bool AlterInfo::IsAddUniqueConstraint() const {
	if (type != AlterType::ALTER_TABLE) {
		return false;
	}

	auto &table_info = Cast<AlterTableInfo>();
	if (table_info.alter_table_type != AlterTableType::ADD_CONSTRAINT) {
		return false;
	}

	auto &constraint_info = table_info.Cast<AddConstraintInfo>();
	return constraint_info.constraint->type == ConstraintType::UNIQUE;
}

} // namespace duckdb
