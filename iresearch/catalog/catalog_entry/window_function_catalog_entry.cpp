#include "iresearch/catalog/catalog_entry/window_function_catalog_entry.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/parser/parsed_data/create_window_function_info.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/catalog/catalog.hpp"

namespace duckdb {

WindowFunctionCatalogEntry::WindowFunctionCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema,
                                                       CreateWindowFunctionInfo &info)
    : FunctionEntry(Type, catalog, schema, info), functions(info.functions) {
	functions.ApplyToFunctions(
	    [&](WindowFunction &function) { function.SetQualifiedName(schema.GetQualifiedName(name)); });
}

} // namespace duckdb
