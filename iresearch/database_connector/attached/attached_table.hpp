#pragma once

#include <string>

#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/database_manager.hpp"

#include "iresearch/database_connector/attached/attached_catalog.hpp"
#include "iresearch/database_connector/attached/attached_exception.hpp"

namespace dbconnector {
namespace attached {

class AttachedTable {
	AttachedCatalog attached_catalog;
	duckdb::optional_ptr<duckdb::TableCatalogEntry> table;

public:
	AttachedTable() {
	}

	explicit operator bool() const noexcept;

	bool operator!() const noexcept;

	template <typename T>
	T &Get() {
		if (!table) {
			throw AttachedException("Attached catalog table is not initialized");
		}
		return table->Cast<T>();
	}

	AttachedCatalog &GetCatalog();

	static AttachedTable Lookup(duckdb::ClientContext &ctx, const std::string &catalog_type,
	                            const duckdb::QualifiedName &name);

private:
	AttachedTable(AttachedCatalog attached_catalog, duckdb::TableCatalogEntry &table);
};

} // namespace attached
} // namespace dbconnector
