#include "server/catalog/entry/aggregate_function.hpp"
#include "server/catalog/catalog.hpp"
#include "server/parser/parsed_data/create_aggregate_function_info.hpp"
#include "server/catalog/entry/schema.hpp"
#include "server/database/attached_database.hpp"

namespace duckdb {

AggregateFunctionCatalogEntry::AggregateFunctionCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema,
                                                             CreateAggregateFunctionInfo &info)
    : FunctionEntry(CatalogType::AGGREGATE_FUNCTION_ENTRY, catalog, schema, info), functions(info.functions) {
	functions.ApplyToFunctions([&](AggregateFunction &function) { FinalizeFunction(function); });
}

void AggregateFunctionCatalogEntry::FinalizeFunction(AggregateFunction &function) const {
	function.SetQualifiedName(GetQualifiedName(name));
}

} // namespace duckdb
