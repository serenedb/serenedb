#include "iresearch/parser/parsed_data/comment_on_column_info.hpp"
#include <absl/strings/str_cat.h>
#include "iresearch/catalog/catalog.hpp"

namespace duckdb {

SetColumnCommentInfo::SetColumnCommentInfo()
    : AlterInfo(AlterType::SET_COLUMN_COMMENT,
                QualifiedName(Identifier::InvalidCatalog(), Identifier::InvalidSchema(), ""),
                OnEntryNotFound::THROW_EXCEPTION),
      catalog_entry_type(CatalogType::INVALID), column_name(""), comment_value(Value()) {
}

SetColumnCommentInfo::SetColumnCommentInfo(Identifier catalog, Identifier schema, Identifier name,
                                           Identifier column_name, Value comment_value, OnEntryNotFound if_not_found)
    : AlterInfo(AlterType::SET_COLUMN_COMMENT, QualifiedName(std::move(catalog), std::move(schema), std::move(name)),
                if_not_found),
      catalog_entry_type(CatalogType::INVALID), column_name(std::move(column_name)),
      comment_value(std::move(comment_value)) {
}

std::unique_ptr<AlterInfo> SetColumnCommentInfo::Copy() const {
	auto result = std::make_unique<SetColumnCommentInfo>(GetQualifiedName().Catalog(), GetQualifiedName().Schema(),
	                                              GetQualifiedName().Name(), column_name, comment_value, if_not_found);
	result->type = type;
	return std::move(result);
}

std::string SetColumnCommentInfo::ToString() const {
	D_ASSERT(catalog_entry_type == CatalogType::INVALID);
	return absl::StrCat("COMMENT ON COLUMN ",
	                    GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA), ".",
	                    SQLIdentifier::ToString(column_name), " IS ", comment_value.ToSQLString(), ";");
}

// Note: this is a bit of a weird one: the exact type is not yet known: it can be either a view or a column this needs
//       to be resolved at bind time. If type is invalid here, the CommentOnColumnInfo was not properly resolved first
CatalogType SetColumnCommentInfo::GetCatalogType() const {
	if (catalog_entry_type == CatalogType::INVALID) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Attempted to access unresolved "));
	}
	return catalog_entry_type;
}

} // namespace duckdb
