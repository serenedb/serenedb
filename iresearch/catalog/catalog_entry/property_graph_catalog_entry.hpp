//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/catalog_entry/property_graph_catalog_entry.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/standard_entry.hpp"
#include "iresearch/parser/parsed_data/create_property_graph_info.hpp"

namespace duckdb {

class PropertyGraphCatalogEntry : public StandardEntry {
public:
	static constexpr const CatalogType Type = CatalogType::PROPERTY_GRAPH_ENTRY;
	static constexpr const char *Name = "property graph";

	PropertyGraphCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreatePropertyGraphInfo &info);

	const vector<PropertyGraphElement> &Elements() const {
		return elements;
	}
	const vector<PropertyGraphName> &Labels() const {
		return labels;
	}
	const vector<PropertyGraphName> &Properties() const {
		return properties;
	}

	unique_ptr<CreateInfo> GetInfo() const final;
	unique_ptr<CatalogEntry> AlterEntry(ClientContext &context, AlterInfo &info) final;
	unique_ptr<CatalogEntry> Copy(ClientContext &context) const final;
	string ToSQL() const final;
	vector<idx_t> GetSubObjectOids() const final;

private:
	vector<PropertyGraphElement> elements;
	vector<PropertyGraphName> labels;
	vector<PropertyGraphName> properties;
};

} // namespace duckdb
