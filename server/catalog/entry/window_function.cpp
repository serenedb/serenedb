#include "server/catalog/entry/window_function.hpp"
#include "server/database/database.hpp"
#include "server/parser/parsed_data/create_window_function_info.hpp"
#include "server/catalog/entry/schema.hpp"
#include "server/database/attached_database.hpp"
#include "server/catalog/catalog.hpp"

namespace duckdb {

WindowFunctionCatalogEntry::WindowFunctionCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema,
                                                       CreateWindowFunctionInfo &info)
    : FunctionEntry(Type, catalog, schema, info), functions(info.functions) {
	functions.ApplyToFunctions(
	    [&](WindowFunction &function) { function.SetQualifiedName(schema.GetQualifiedName(name)); });
}

} // namespace duckdb
