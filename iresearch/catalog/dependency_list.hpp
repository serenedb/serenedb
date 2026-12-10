//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/dependency_list.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/catalog_entry_map.hpp"
#include "iresearch/common/types/hash.hpp"
#include "iresearch/common/enums/catalog_type.hpp"
#include "iresearch/catalog/dependency.hpp"

namespace duckdb {
class Catalog;
class CatalogEntry;
struct CreateInfo;
class SchemaCatalogEntry;
struct CatalogTransaction;
class LogicalDependencyList;

//! The path of (nested) schemas that contain this entry, outermost first (empty for a top-level schema)
vector<Identifier> GetSchemaPath(const CatalogEntry &entry);
vector<Identifier> GetSchemaPath(CatalogTransaction transaction, const CatalogEntry &entry);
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
	LogicalDependency();
	LogicalDependency(optional_ptr<Catalog> catalog, CatalogEntryInfo entry, Identifier catalog_str);
	bool Refers(const CatalogEntry &target) const;

public:
	void Serialize(Serializer &serializer) const;
	static LogicalDependency Deserialize(Deserializer &deserializer);
};

struct LogicalDependencyHashFunction {
	uint64_t operator()(const LogicalDependency &a) const;
};

struct LogicalDependencyEquality {
	bool operator()(const LogicalDependency &a, const LogicalDependency &b) const;
};

//! The LogicalDependencyList containing LogicalDependency objects, not looked up in the catalog yet
class LogicalDependencyList {
	using create_info_set_t =
	    unordered_set<LogicalDependency, LogicalDependencyHashFunction, LogicalDependencyEquality>;

public:
	DUCKDB_API void AddDependency(CatalogEntry &entry);
	DUCKDB_API void AddDependency(CatalogEntry &entry, DependencyDependentFlags flags);
	DUCKDB_API void AddDependency(const LogicalDependency &entry);
	DUCKDB_API bool Contains(CatalogEntry &entry);

public:
	void Serialize(Serializer &serializer) const;
	static LogicalDependencyList Deserialize(Deserializer &deserializer);
	bool operator==(const LogicalDependencyList &other) const;
	const create_info_set_t &Set() const;

private:
	create_info_set_t set;
};

} // namespace duckdb
