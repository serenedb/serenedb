#include "iresearch/planner/binding_alias.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/standard_entry.hpp"
#include "iresearch/common/sql_identifier.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <algorithm>

namespace duckdb {

//! Build a QualifiedName holding [schema path..., alias], skipping empty schema components
static QualifiedName MakeSchemaAlias(const std::vector<Identifier> &schema_path, Identifier alias) {
	std::vector<Identifier> path;
	path.reserve(schema_path.size() + 1);
	for (auto &schema : schema_path) {
		// an empty identifier means the schema is absent
		if (!schema.empty()) {
			path.push_back(schema);
		}
	}
	return QualifiedName(std::move(path), std::move(alias));
}

BindingAlias::BindingAlias() {
}

BindingAlias::BindingAlias(Identifier alias_p) : qualified_name(std::move(alias_p)) {
}

BindingAlias::BindingAlias(Identifier schema_p, Identifier alias_p)
    : qualified_name(Identifier(), std::move(schema_p), std::move(alias_p)) {
}

BindingAlias::BindingAlias(Identifier catalog_p, Identifier schema_p, Identifier alias_p)
    : catalog(std::move(catalog_p)), qualified_name(Identifier(), std::move(schema_p), std::move(alias_p)) {
}

BindingAlias::BindingAlias(Identifier catalog_p, const std::vector<Identifier> &schema_path_p, Identifier alias_p)
    : catalog(std::move(catalog_p)), qualified_name(MakeSchemaAlias(schema_path_p, std::move(alias_p))) {
}

BindingAlias::BindingAlias(const StandardEntry &entry)
    : catalog(entry.ParentCatalog().GetName()), qualified_name(MakeSchemaAlias(entry.ParentSchemaPath(), entry.name)) {
}

bool BindingAlias::IsSet() const {
	return !qualified_name.Name().empty();
}

const Identifier &BindingAlias::GetAlias() const {
	if (!IsSet()) {
		throw InternalException("Calling BindingAlias::GetAlias on a non-set alias");
	}
	return qualified_name.Name();
}

std::span<const Identifier> BindingAlias::GetSchemaPath() const {
	auto &path = qualified_name.Path();
	// the path is [schema path..., alias] - everything but the trailing alias is the schema path
	if (path.empty()) {
		return {};
	}
	return std::span(path).first(path.size() - 1);
}

std::string BindingAlias::ToString() const {
	auto path = absl::StrJoin(qualified_name.Path(), ".", SQLIdentifierFormatter());
	if (catalog.empty()) {
		return path;
	}
	// the catalog is stored separately from the [schema path..., alias] path
	return absl::StrCat(SQLIdentifier::ToString(catalog), path.empty() ? "" : ".", path);
}

bool BindingAlias::Matches(const BindingAlias &other, NameCase rule) const {
	return SameName(qualified_name.Name(), other.qualified_name.Name(), rule) &&
	       MatchesQualification(other.catalog, other.GetSchemaPath(), rule);
}

bool BindingAlias::MatchesQualification(const Identifier &other_catalog, std::span<const Identifier> other_schema_path,
                                        NameCase rule) const {
	const bool exact = rule == NameCase::Exact;
	const auto schema_path = GetSchemaPath();
	if (other_schema_path.size() > schema_path.size() ||
	    (exact && !other_schema_path.empty() && other_schema_path.size() < schema_path.size())) {
		return false;
	}
	const IdentifierEquality same(exact);
	return (other_catalog.empty() || same(catalog, other_catalog)) &&
	       std::ranges::equal(other_schema_path, schema_path.last(other_schema_path.size()), same);
}

bool BindingAlias::operator==(const BindingAlias &other) const {
	return catalog == other.catalog && qualified_name == other.qualified_name;
}

} // namespace duckdb
