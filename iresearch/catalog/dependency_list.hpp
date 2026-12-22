//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/dependency_list.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/catalog_entry_map.hpp"
#include "iresearch/common/enums/catalog_type.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/catalog/dependency.hpp"

namespace duckdb {
class Catalog;
class CatalogEntry;
struct CreateInfo;
class SchemaCatalogEntry;
struct CatalogTransaction;
class LogicalDependencyList;

//! The path of (nested) schemas that contain this entry, outermost first (empty for a top-level schema)
std::vector<Identifier> GetSchemaPath(const CatalogEntry &entry);
std::vector<Identifier> GetSchemaPath(CatalogTransaction transaction, const CatalogEntry &entry);
//! Whether an entry of the dependent catalog can depend on an entry of the subject catalog
bool CanDepend(Catalog &dependent, Catalog &subject);

//! A minimal representation of a CreateInfo / CatalogEntry
//! enough to look up the entry inside SchemaCatalogEntry::GetEntry
struct LogicalDependency {
public:
	CatalogEntryInfo entry;
	Identifier catalog;
	//! Whether this dependency is automatically satisfied and must never block a DROP/ALTER of the entry it depends on
	DependencyDependentFlags flags = DependencyDependentFlags().SetBlocking();
	bool owned_by = false;
	subdependency_set_t subdependencies;
	idx_t oid = 0;

public:
	explicit LogicalDependency(CatalogEntry &entry);
	LogicalDependency(optional_ptr<Catalog> catalog, CatalogEntryInfo entry, Identifier catalog_str);

public:
	bool operator==(const LogicalDependency &other) const;
	template <typename H>
	friend H AbslHashValue(H state, const LogicalDependency &dependency) {
		return H::combine(std::move(state), dependency.entry.type, dependency.entry.name, dependency.entry.schema_path,
		                  dependency.catalog);
	}

	void Serialize(Serializer &serializer) const;
	static LogicalDependency Deserialize(Deserializer &deserializer);
};

//! The LogicalDependencyList containing LogicalDependency objects, not looked up in the catalog yet
class LogicalDependencyList {
	using create_info_set_t = irs::containers::NodeHashSet<LogicalDependency>;

public:
	DUCKDB_API void AddDependency(CatalogEntry &entry);
	DUCKDB_API void AddDependency(CatalogEntry &entry, DependencyDependentFlags flags);
	DUCKDB_API void AddDependency(const LogicalDependency &entry);
	DUCKDB_API bool Contains(CatalogEntry &entry);

public:
	void Serialize(Serializer &serializer) const;
	static LogicalDependencyList Deserialize(Deserializer &deserializer);
	bool operator==(const LogicalDependencyList &other) const = default;
	const create_info_set_t &Set() const;

private:
	create_info_set_t set;
};

} // namespace duckdb
