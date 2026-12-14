//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/default/default_generator.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/catalog_entry.hpp"
#include "iresearch/common/atomic.hpp"

namespace duckdb {
class ClientContext;

class DefaultGenerator {
public:
	explicit DefaultGenerator(Catalog &catalog);
	virtual ~DefaultGenerator();

	Catalog &catalog;
	std::atomic<bool> created_all_entries;

public:
	//! Creates a default entry with the specified name, or returns nullptr if no such entry can be generated
	virtual std::unique_ptr<CatalogEntry> CreateDefaultEntry(ClientContext &context, const Identifier &entry_name);
	virtual std::unique_ptr<CatalogEntry> CreateDefaultEntry(CatalogTransaction transaction, const Identifier &entry_name);
	//! Get a list of all default entries in the generator
	virtual std::vector<Identifier> GetDefaultEntries() = 0;
	//! Whether or not we should keep the lock while calling CreateDefaultEntry
	//! If this is set to false, CreateDefaultEntry might be called multiple times in parallel also for the same entry
	//! Otherwise it will be called exactly once per entry
	virtual bool LockDuringCreate() const {
		return false;
	}

protected:
	bool ServesDefaults(const Identifier &schema, const Identifier &defaults) const;
	std::string SystemObjectSQL(const char *sql, const char *const references[]) const;
};

} // namespace duckdb
