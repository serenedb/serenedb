#include "iresearch/catalog/standard_entry.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_transaction.hpp"

namespace duckdb {

StandardEntry::StandardEntry(CatalogType type, SchemaCatalogEntry &schema, Catalog &catalog, Identifier name, idx_t oid)
    : InCatalogEntry(type, catalog, std::move(name), oid), schema_info(schema.GetSchemaInfo()) {
}

SchemaCatalogEntry &StandardEntry::ParentSchema(CatalogTransaction transaction) const {
	auto visible = schema_info->versions->GetVisible(transaction.view);
	if (visible) {
		return visible->Cast<SchemaCatalogEntry>();
	}
	auto path = schema_info->Path();
	auto schema = catalog.GetSchema(transaction, path, OnEntryNotFound::RETURN_NULL);
	if (schema && schema->GetSchemaInfo() == schema_info) {
		return *schema;
	}
	optional_ptr<SchemaCatalogEntry> found;
	if (transaction.context) {
		catalog.ScanSchemas(*transaction.context, [&](SchemaCatalogEntry &root) {
			root.ScanSchemaTree(transaction, [&](SchemaCatalogEntry &candidate) {
				if (candidate.GetSchemaInfo() == schema_info) {
					found = &candidate;
				}
			});
		});
	}
	if (found) {
		return *found;
	}
	return *catalog.GetSchema(transaction, path, OnEntryNotFound::THROW_EXCEPTION);
}

Identifier StandardEntry::ParentSchemaName(CatalogTransaction transaction) const {
	return schema_info->Name(transaction.view);
}

std::vector<Identifier> StandardEntry::ParentSchemaPath(CatalogTransaction transaction) const {
	return schema_info->Path(transaction.view);
}

QualifiedName StandardEntry::GetQualifiedName(const Identifier &entry_name) const {
	return QualifiedName::FromCatalogSchema(catalog.GetName(), schema_info->Path(), entry_name);
}

} // namespace duckdb
