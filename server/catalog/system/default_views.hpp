//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/default/default_views.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/parser/parsed_data/create_view_info.hpp"
#include "server/catalog/system/default_generator.hpp"

namespace duckdb {
class SchemaCatalogEntry;

class DefaultViewGenerator : public DefaultGenerator {
public:
	DefaultViewGenerator(Catalog &catalog, SchemaCatalogEntry &schema);

	SchemaCatalogEntry &schema;

public:
	std::unique_ptr<CatalogEntry> CreateDefaultEntry(ClientContext &context, const Identifier &entry_name) override;
	std::vector<Identifier> GetDefaultEntries() override;

private:
	bool ServesViewsOf(const Identifier &view_schema) const;
	std::unique_ptr<CreateViewInfo> GetDefaultView(const Identifier &input_schema, const Identifier &input_name) const;
};

} // namespace duckdb
