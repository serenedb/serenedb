#include "iresearch/catalog/similar_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

std::string SimilarCatalogEntry::GetQualifiedName(bool qualify_catalog, bool qualify_schema) const {
	D_ASSERT(Found());
	const std::string_view catalog_name =
	    qualify_catalog ? schema->catalog.GetName().GetIdentifierName() : std::string_view {};
	const std::string_view schema_name = qualify_schema ? schema->name.GetIdentifierName() : std::string_view {};
	return absl::StrCat(catalog_name, !catalog_name.empty() && qualify_schema ? "." : "", schema_name,
	                    catalog_name.empty() && schema_name.empty() ? "" : ".", name.GetIdentifierName());
}

} // namespace duckdb
