//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/standard_entry.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/catalog_entry.hpp"
#include "iresearch/catalog/schema_info.hpp"
#include "iresearch/parser/qualified_name.hpp"

namespace duckdb {
class SchemaCatalogEntry;

//! A StandardEntry is a catalog entry that is a member of a schema
class StandardEntry : public InCatalogEntry {
public:
	StandardEntry(CatalogType type, SchemaCatalogEntry &schema, Catalog &catalog, Identifier name, idx_t oid = 0);
	~StandardEntry() override {
	}

	shared_ptr<SchemaInfo> schema_info;

public:
	Identifier ParentSchemaName() const override {
		return schema_info->Name();
	}
	Identifier ParentSchemaName(CatalogTransaction transaction) const override;
	vector<Identifier> ParentSchemaPath() const override {
		return schema_info->Path();
	}
	vector<Identifier> ParentSchemaPath(CatalogTransaction transaction) const override;
	idx_t ParentSchemaOid() const override {
		return schema_info->oid;
	}
	SchemaCatalogEntry &ParentSchema(CatalogTransaction transaction) const override;
	using CatalogEntry::ParentSchema;
	//! The fully qualified name of an entry in this entry's schema: [catalog, schema path..., entry_name]
	QualifiedName GetQualifiedName(const Identifier &entry_name) const;
	DUCKDB_API unique_ptr<CatalogEntry> CopyToSchema(ClientContext &context, const Identifier &schema) const;
};

} // namespace duckdb
