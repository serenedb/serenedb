#include "iresearch/catalog/dependency_list.hpp"
#include "iresearch/catalog/catalog_entry.hpp"
#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/privileges.hpp"

namespace duckdb {

std::vector<Identifier> GetSchemaPath(const CatalogEntry &entry) {
	if (entry.type == CatalogType::SCHEMA_ENTRY) {
		return entry.Cast<SchemaCatalogEntry>().GetParentSchemaPath();
	}
	if (IsCatalogLevel(entry.type) || entry.type == CatalogType::REPLICATION_ORIGIN_ENTRY) {
		return std::vector<Identifier>();
	}
	return entry.ParentSchemaPath();
}

std::vector<Identifier> GetSchemaPath(CatalogTransaction transaction, const CatalogEntry &entry) {
	if (entry.type == CatalogType::SCHEMA_ENTRY) {
		return entry.Cast<SchemaCatalogEntry>().GetParentSchemaPath(transaction);
	}
	if (IsCatalogLevel(entry.type) || entry.type == CatalogType::REPLICATION_ORIGIN_ENTRY) {
		return std::vector<Identifier>();
	}
	return entry.ParentSchemaPath(transaction);
}

bool CanDepend(Catalog &dependent, Catalog &subject) {
	return &dependent == &subject || (dependent.CrossCatalogDependencies() && subject.CrossCatalogDependencies());
}

bool LogicalDependency::operator==(const LogicalDependency &other) const {
	const IdentifierEquality same(true);
	return entry.type == other.entry.type && same(entry.name, other.entry.name) &&
	       CatalogEntryInfo::SamePath(entry.schema_path, other.entry.schema_path) && same(catalog, other.catalog);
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
	const auto [it, inserted] = set.insert(entry);
	if (inserted) {
		return;
	}
	// Merge flags instead of discarding the new ones - the same subject can be depended on for multiple reasons
	auto node = set.extract(it);
	auto &merged = node.value();
	merged.flags.Apply(entry.flags);
	merged.owned_by |= entry.owned_by;
	merged.subdependencies.insert(entry.subdependencies.begin(), entry.subdependencies.end());
	set.insert(std::move(node));
}

bool LogicalDependencyList::Contains(CatalogEntry &entry) {
	return set.contains(LogicalDependency(entry));
}

const LogicalDependencyList::create_info_set_t &LogicalDependencyList::Set() const {
	return set;
}

} // namespace duckdb
