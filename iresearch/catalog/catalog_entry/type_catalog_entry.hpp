//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/catalog_entry/type_catalog_entry.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/standard_entry.hpp"
#include <absl/synchronization/mutex.h>
#include "iresearch/parser/parsed_data/create_type_info.hpp"
#include "iresearch/catalog/dependency_list.hpp"

namespace duckdb {

//! A type catalog entry
class TypeCatalogEntry : public StandardEntry {
public:
	static constexpr const CatalogType Type = CatalogType::TYPE_ENTRY;
	static constexpr const char *Name = "type";

public:
	//! Create a TypeCatalogEntry and initialize storage for it
	TypeCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateTypeInfo &info);

	LogicalType user_type;

	//! The constructors that bind type modifiers to this type. Always holds at least one overload - a type that takes
	//! no modifiers has a single constructor that resolves to user_type.
	TypeConstructorSet constructors;

public:
	std::unique_ptr<CreateInfo> GetInfo() const override;
	std::unique_ptr<CatalogEntry> Copy(ClientContext &context) const override;

	std::string ToSQL() const override;
};
} // namespace duckdb
