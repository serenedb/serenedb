#pragma once

#include "iresearch/catalog/catalog_entry/view_catalog_entry.hpp"

namespace duckdb {

//! An unsupported view remains visible to catalog inspection and DROP without executable placeholder SQL.
class UnsupportedIcebergViewEntry : public ViewCatalogEntry {
public:
	UnsupportedIcebergViewEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateViewInfo &info, std::string reason);
	const SelectStatement &GetQuery() override;
	void BindView(ClientContext &context) override;
	std::unique_ptr<CreateInfo> GetInfo() const override;
	std::unique_ptr<CatalogEntry> Copy(ClientContext &context) const override;
	std::string ToSQL(CatalogTransaction transaction) const override;

private:
	std::string reason;
};

} // namespace duckdb
