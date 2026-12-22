//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/default/default_coordinate_systems.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/catalog/system/default_generator.hpp"
#include "iresearch/utils/containers/array_ptr.hpp"
#include "server/catalog/system/default_table_functions.hpp"

namespace duckdb {
class SchemaCatalogEntry;

class DefaultCoordinateSystemGenerator : public DefaultGenerator {
public:
	DefaultCoordinateSystemGenerator(Catalog &catalog, SchemaCatalogEntry &schema);

	SchemaCatalogEntry &schema;

public:
	std::unique_ptr<CatalogEntry> CreateDefaultEntry(ClientContext &context, const Identifier &entry_name) override;
	std::vector<Identifier> GetDefaultEntries() override;
};

} // namespace duckdb
