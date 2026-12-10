#include "iresearch/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "iresearch/parser/parsed_data/create_copy_function_info.hpp"

namespace duckdb {

constexpr const char *CopyFunctionCatalogEntry::Name;

CopyFunctionCatalogEntry::CopyFunctionCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema,
                                                   CreateCopyFunctionInfo &info)
    : StandardEntry(CatalogType::COPY_FUNCTION_ENTRY, schema, catalog, info.GetCopyFunctionName()),
      function(info.function) {
	this->extension_name = info.extension_name;
}

} // namespace duckdb
