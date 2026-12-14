//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/default/default_views.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/parsed_data/create_view_info.hpp"
#include "iresearch/catalog/default/default_generator.hpp"

namespace duckdb {
class SchemaCatalogEntry;
struct DefaultViewNames;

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

	const DefaultViewNames &view_names;
};

} // namespace duckdb
