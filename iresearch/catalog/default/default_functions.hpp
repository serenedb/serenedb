//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/default/default_functions.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/default/default_generator.hpp"
#include "iresearch/parser/parsed_data/create_macro_info.hpp"

namespace duckdb {
class SchemaCatalogEntry;

struct DefaultMacro {
	const char *schema;
	const char *name;
	const char *macro_definition; // e.g. "(param1, param2) AS expr" or "(x, sep := ',') AS expr"
};

class DefaultFunctionGenerator : public DefaultGenerator {
public:
	DefaultFunctionGenerator(Catalog &catalog, SchemaCatalogEntry &schema);

	SchemaCatalogEntry &schema;

	DUCKDB_API static std::unique_ptr<CreateMacroInfo> CreateInternalMacroInfo(const DefaultMacro &default_macro);

public:
	std::unique_ptr<CatalogEntry> CreateDefaultEntry(ClientContext &context, const Identifier &entry_name) override;
	std::vector<Identifier> GetDefaultEntries() override;

private:
	std::unique_ptr<CreateFunctionInfo> GetDefaultFunction(const Identifier &input_schema,
	                                                  const Identifier &input_name) const;
};

} // namespace duckdb
