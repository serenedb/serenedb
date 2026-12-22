#pragma once

#include <string>
#include <string_view>

#include "server/catalog/entry/table.hpp"
#include "server/session/client_context.hpp"
#include "server/database/attached_database.hpp"
#include "server/database/manager.hpp"

#include "server/remote/common/attached/catalog.hpp"
#include "server/remote/common/attached/exception.hpp"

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

	static AttachedTable Lookup(duckdb::ClientContext &ctx, std::string_view catalog_type,
	                            const duckdb::QualifiedName &name);

private:
	AttachedTable(AttachedCatalog attached_catalog, duckdb::TableCatalogEntry &table);
};

} // namespace attached
} // namespace dbconnector
