#include "iresearch/catalog/dependency_list.hpp"
#include "iresearch/catalog/catalog_entry.hpp"
#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/privileges.hpp"

namespace duckdb {

vector<Identifier> GetSchemaPath(const CatalogEntry &entry) {
	if (entry.type == CatalogType::SCHEMA_ENTRY) {
		return entry.Cast<SchemaCatalogEntry>().GetParentSchemaPath();
	}
	if (IsCatalogLevel(entry.type) || entry.type == CatalogType::REPLICATION_ORIGIN_ENTRY) {
		return vector<Identifier>();
	}
	return entry.ParentSchemaPath();
}

vector<Identifier> GetSchemaPath(CatalogTransaction transaction, const CatalogEntry &entry) {
	if (entry.type == CatalogType::SCHEMA_ENTRY) {
		return entry.Cast<SchemaCatalogEntry>().GetParentSchemaPath(transaction);
	}
	if (IsCatalogLevel(entry.type) || entry.type == CatalogType::REPLICATION_ORIGIN_ENTRY) {
		return vector<Identifier>();
	}
	return entry.ParentSchemaPath(transaction);
}

bool CanDepend(Catalog &dependent, Catalog &subject) {
	return &dependent == &subject || (dependent.CrossCatalogDependencies() && subject.CrossCatalogDependencies());
}

uint64_t LogicalDependencyHashFunction::operator()(const LogicalDependency &a) const {
	auto &name = a.entry.name;
	auto &type = a.entry.type;
	auto &catalog = a.catalog;

	hash_t hash = duckdb::Hash(name.c_str());
	for (auto &schema : a.entry.schema_path) {
		hash = CombineHash(hash, duckdb::Hash(schema.c_str()));
	}
	hash = CombineHash(hash, duckdb::Hash(catalog.c_str()));
	hash = CombineHash(hash, duckdb::Hash<uint8_t>(static_cast<uint8_t>(type)));
	return hash;
}

bool LogicalDependencyEquality::operator()(const LogicalDependency &a, const LogicalDependency &b) const {
	IdentifierEquality same(true);
	if (a.entry.type != b.entry.type) {
		return false;
	}
	if (!same(a.entry.name, b.entry.name)) {
		return false;
	}
	if (!CatalogEntryInfo::SamePath(a.entry.schema_path, b.entry.schema_path)) {
		return false;
	}
	if (!same(a.catalog, b.catalog)) {
		return false;
	}
	return true;
}

LogicalDependency::LogicalDependency() : entry(), catalog() {
}

LogicalDependency::LogicalDependency(CatalogEntry &entry) {
	this->entry.schema_path = GetSchemaPath(entry);
	this->entry.name = entry.name;
	this->entry.type = entry.type;
	catalog = entry.ParentCatalog().GetName();
	oid = entry.oid;
}

LogicalDependency::LogicalDependency(optional_ptr<Catalog> catalog_p, CatalogEntryInfo entry_p, Identifier catalog_str)
    : entry(std::move(entry_p)), catalog(std::move(catalog_str)) {
	if (catalog_p) {
		catalog = catalog_p->GetName();
	}
}

bool LogicalDependency::Refers(const CatalogEntry &target) const {
	D_ASSERT(oid && target.oid);
	return oid == target.oid;
}

void LogicalDependencyList::AddDependency(CatalogEntry &entry) {
	AddDependency(entry, DependencyDependentFlags().SetBlocking());
}

void LogicalDependencyList::AddDependency(CatalogEntry &entry, DependencyDependentFlags flags) {
	if (entry.internal) {
		return;
	}
	LogicalDependency dependency(entry);
	dependency.flags = std::move(flags);
	AddDependency(dependency);
}

void LogicalDependencyList::AddDependency(const LogicalDependency &entry) {
	auto it = set.find(entry);
	if (it == set.end()) {
		set.insert(entry);
		return;
	}
	// Merge flags instead of discarding the new ones - the same subject can be depended on for multiple reasons
	auto merged = *it;
	merged.flags.Apply(entry.flags);
	merged.owned_by = merged.owned_by || entry.owned_by;
	merged.subdependencies.insert(entry.subdependencies.begin(), entry.subdependencies.end());
	set.erase(it);
	set.insert(std::move(merged));
}

bool LogicalDependencyList::Contains(CatalogEntry &entry_p) {
	LogicalDependency logical_entry(entry_p);
	return set.count(logical_entry);
}

const LogicalDependencyList::create_info_set_t &LogicalDependencyList::Set() const {
	return set;
}

bool LogicalDependencyList::operator==(const LogicalDependencyList &other) const {
	if (set.size() != other.set.size()) {
		return false;
	}

	for (auto &entry : set) {
		if (!other.set.count(entry)) {
			return false;
		}
	}
	return true;
}

} // namespace duckdb
