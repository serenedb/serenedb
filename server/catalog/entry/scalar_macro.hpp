//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/catalog_entry/macro_catalog_entry.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/catalog/standard_entry.hpp"
#include "server/parser/parsed_data/create_macro_info.hpp"
#include "server/catalog/entry/macro.hpp"

namespace duckdb {

//! A macro function in the catalog
class ScalarMacroCatalogEntry : public MacroCatalogEntry {
public:
	static constexpr const CatalogType Type = CatalogType::MACRO_ENTRY;
	static constexpr const char *Name = "macro function";

public:
	ScalarMacroCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateMacroInfo &info);

	std::unique_ptr<CatalogEntry> Copy(ClientContext &context) const override;
};
} // namespace duckdb
