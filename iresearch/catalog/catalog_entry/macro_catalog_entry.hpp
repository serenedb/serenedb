//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/catalog_entry/macro_catalog_entry.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/catalog_entry/function_entry.hpp"
#include "iresearch/function/macro_function.hpp"
#include "iresearch/parser/parsed_data/create_macro_info.hpp"
#include "iresearch/function/function_set.hpp"

namespace duckdb {

//! A macro function in the catalog
class MacroCatalogEntry : public FunctionEntry {
public:
	MacroCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateMacroInfo &info);

	static std::unique_ptr<MacroCatalogEntry> Create(Catalog &catalog, SchemaCatalogEntry &schema, CreateMacroInfo &info);

	//! The macro function
	std::vector<std::unique_ptr<MacroFunction>> macros;
	//! Whether this is a procedure (CALL only, not usable in SELECT/FROM)
	bool is_procedure = false;

public:
	std::unique_ptr<CreateInfo> GetInfo() const override;
	std::unique_ptr<CatalogEntry> AlterEntry(CatalogTransaction transaction, AlterInfo &info) override;
	std::vector<idx_t> GetSubObjectOids() const override;

	idx_t OverloadOid(const MacroFunction &overload) const;
	const Permissions &OverloadPermissions(const MacroFunction &overload) const;
	PrivilegeTarget OverloadTarget(const MacroFunction &overload) const;
	const Value &OverloadComment(const MacroFunction &overload) const;
	optional_ptr<MacroFunction> FindOverload(idx_t overload_oid) const;

	std::string ToSQL() const override;
};

} // namespace duckdb
