//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/catalog_entry/function_entry.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/standard_entry.hpp"
#include "iresearch/parser/parsed_data/create_function_info.hpp"

namespace duckdb {

//! A function in the catalog
class FunctionEntry : public StandardEntry {
public:
	FunctionEntry(CatalogType type, Catalog &catalog, SchemaCatalogEntry &schema, CreateFunctionInfo &info)
	    : StandardEntry(type, schema, catalog, info.GetFunctionName(), info.oid) {
		descriptions = std::move(info.descriptions);
		alias_of = std::move(info.alias_of);
		this->dependencies = info.dependencies;
		this->internal = info.internal;
		this->extension_name = info.extension_name;
		required_capability = info.required_capability;
	}

	Identifier alias_of;
	std::vector<FunctionDescription> descriptions;
	RoleCapability required_capability = RoleCapability::None;
};
} // namespace duckdb
