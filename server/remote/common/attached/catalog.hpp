#pragma once

#include <string>
#include <string_view>

#include "server/catalog/catalog.hpp"
#include "server/session/client_context.hpp"
#include "server/database/attached_database.hpp"
#include "server/database/manager.hpp"

#include "server/remote/common/attached/exception.hpp"

namespace dbconnector {
namespace attached {

class AttachedCatalog {
	std::shared_ptr<duckdb::AttachedDatabase> database;
	duckdb::optional_ptr<duckdb::Catalog> catalog;

public:
	AttachedCatalog() {
	}

	explicit operator bool() const noexcept;

	bool operator!() const noexcept;

	template <typename T>
	T &Get() {
		if (!catalog) {
			throw AttachedException("Attached catalog is not initialized");
		}
		return catalog->Cast<T>();
	}

	static AttachedCatalog Lookup(duckdb::ClientContext &ctx, std::string_view catalog_type,
	                              const duckdb::Identifier &name);

private:
	AttachedCatalog(std::shared_ptr<duckdb::AttachedDatabase> database, duckdb::Catalog &catalog);
};

} // namespace attached
} // namespace dbconnector
