#include "iresearch/catalog/catalog_entry/property_graph_catalog_entry.hpp"

#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/parser/parsed_data/alter_property_graph_info.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"

#include <absl/algorithm/container.h>

namespace duckdb {

namespace {

void AddName(vector<PropertyGraphName> &names, const vector<PropertyGraphName> &stored, const Identifier &name) {
	if (absl::c_any_of(names, [&](auto &known) { return known.name == name; })) {
		return;
	}
	auto found = absl::c_find_if(stored, [&](auto &known) { return known.name == name; });
	names.push_back({name, found == stored.end() ? 0 : found->oid});
}

} // namespace

PropertyGraphCatalogEntry::PropertyGraphCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema,
                                                     CreatePropertyGraphInfo &info)
    : StandardEntry(CatalogType::PROPERTY_GRAPH_ENTRY, schema, catalog, info.GetQualifiedName().Name(), info.oid) {
	const auto assign = [&](idx_t &oid) {
		oid = AssignPostgresOid(catalog, info.internal, oid, 1);
	};
	elements.reserve(info.elements.size());
	for (auto &element : info.elements) {
		auto &copy = elements.emplace_back(element.Copy());
		assign(copy.oid);
		for (auto &label : copy.labels) {
			assign(label.oid);
			AddName(labels, info.labels, label.name);
			for (auto &property : label.properties) {
				assign(property.oid);
				AddName(properties, info.properties, property.name);
			}
		}
	}
	absl::c_for_each(labels, [&](auto &label) { assign(label.oid); });
	absl::c_for_each(properties, [&](auto &property) { assign(property.oid); });
	temporary = info.temporary;
	comment = info.comment;
	tags = info.tags;
	dependencies = info.dependencies;
	permissions = info.permissions;
}

unique_ptr<CreateInfo> PropertyGraphCatalogEntry::GetInfo() const {
	auto result = make_uniq<CreatePropertyGraphInfo>();
	result->SetQualifiedName(GetQualifiedName(name));
	result->elements.reserve(elements.size());
	for (auto &element : elements) {
		result->elements.push_back(element.Copy());
	}
	result->labels = labels;
	result->properties = properties;
	result->temporary = temporary;
	result->comment = comment;
	result->tags = tags;
	result->dependencies = dependencies;
	result->permissions = permissions;
	return std::move(result);
}

unique_ptr<CatalogEntry> PropertyGraphCatalogEntry::AlterEntry(ClientContext &context, AlterInfo &info) {
	unique_ptr<CreateInfo> *definition = nullptr;
	if (info.type == AlterType::REPLACE_DEFINITION) {
		definition = &info.Cast<ReplaceDefinitionInfo>().definition;
	} else if (info.type == AlterType::ALTER_PROPERTY_GRAPH) {
		definition = &info.Cast<AlterPropertyGraphInfo>().definition;
	}
	if (!definition || !*definition) {
		return StandardEntry::AlterEntry(context, info);
	}
	auto replaced = (*definition)->Copy();
	replaced->comment = comment;
	replaced->tags = tags;
	auto result = make_uniq<PropertyGraphCatalogEntry>(catalog, ParentSchema(context),
	                                                   replaced->Cast<CreatePropertyGraphInfo>());
	*definition = result->GetInfo();
	return std::move(result);
}

unique_ptr<CatalogEntry> PropertyGraphCatalogEntry::Copy(ClientContext &context) const {
	auto info = GetInfo();
	return make_uniq<PropertyGraphCatalogEntry>(catalog, ParentSchema(context),
	                                            info->Cast<CreatePropertyGraphInfo>());
}

string PropertyGraphCatalogEntry::ToSQL() const {
	return GetInfo()->ToString();
}

vector<idx_t> PropertyGraphCatalogEntry::GetSubObjectOids() const {
	vector<idx_t> oids;
	const auto add = [&](idx_t oid) {
		if (oid) {
			oids.push_back(oid);
		}
	};
	for (auto &element : elements) {
		add(element.oid);
		for (auto &label : element.labels) {
			add(label.oid);
			for (auto &property : label.properties) {
				add(property.oid);
			}
		}
	}
	absl::c_for_each(labels, [&](auto &label) { add(label.oid); });
	absl::c_for_each(properties, [&](auto &property) { add(property.oid); });
	return oids;
}

} // namespace duckdb
