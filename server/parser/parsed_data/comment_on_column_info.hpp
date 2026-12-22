//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/comment_on_column_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/types/identifier.hpp"
#include "server/catalog/type.hpp"
#include "iresearch/types/value.hpp"
#include "server/parser/parsed_data/alter_info.hpp"

namespace duckdb {
class ClientContext;

struct SetColumnCommentInfo : public AlterInfo {
public:
	static constexpr const ParseInfoType TYPE = ParseInfoType::COMMENT_ON_COLUMN_INFO;

public:
	SetColumnCommentInfo();
	SetColumnCommentInfo(Identifier catalog, Identifier schema, Identifier name, Identifier column_name,
	                     Value comment_value, OnEntryNotFound if_not_found);

	//! The resolved Catalog Type
	CatalogType catalog_entry_type;

	//! name of the column to comment on
	Identifier column_name;
	//! The comment, can be NULL or a string
	Value comment_value;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	CatalogType GetCatalogType() const override;
	std::string ToString() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterInfo> Deserialize(Deserializer &deserializer);
};

} // namespace duckdb
