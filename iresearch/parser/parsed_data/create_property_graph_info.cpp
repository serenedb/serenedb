#include "iresearch/parser/parsed_data/create_property_graph_info.hpp"

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

std::string PropertyGraphIdentifier(const Identifier &name) {
	return SQLIdentifier::ToString(name.GetIdentifierName());
}

std::string PropertyGraphIdentifierList(const std::vector<Identifier> &names) {
	return absl::StrJoin(names, ", ",
	                     [](std::string *out, const Identifier &name) { absl::StrAppend(out, PropertyGraphIdentifier(name)); });
}

namespace {

bool IsBareColumn(const PropertyGraphProperty &property) {
	if (property.expression->GetExpressionClass() != ExpressionClass::COLUMN_REF) {
		return false;
	}
	auto &column = property.expression->Cast<ColumnRefExpression>();
	return !column.IsQualified() && column.GetColumnName() == property.name;
}

void EndpointToString(std::string &result, std::string_view clause, const PropertyGraphEndpoint &endpoint) {
	absl::StrAppend(&result, " ", clause);
	if (endpoint.key.empty()) {
		absl::StrAppend(&result, " ", PropertyGraphIdentifier(endpoint.vertex));
		return;
	}
	absl::StrAppend(&result, " KEY (", PropertyGraphIdentifierList(endpoint.key), ") REFERENCES ", PropertyGraphIdentifier(endpoint.vertex), " (",
	                PropertyGraphIdentifierList(endpoint.references), ")");
}

std::string DefaultTableName(const PropertyGraphElement &element) {
	return element.table.ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA);
}

void AppendElement(std::string &result, const PropertyGraphElement &element, std::string_view table) {
	absl::StrAppend(&result, table);
	if (element.alias != element.table.Name()) {
		absl::StrAppend(&result, " AS ", PropertyGraphIdentifier(element.alias));
	}
	if (!element.key.empty()) {
		absl::StrAppend(&result, " KEY (", PropertyGraphIdentifierList(element.key), ")");
	}
	if (element.kind == PropertyGraphElementKind::EDGE) {
		EndpointToString(result, "SOURCE", element.source);
		EndpointToString(result, "DESTINATION", element.destination);
	}
	std::vector<const PropertyGraphLabel *> labels;
	labels.reserve(element.labels.size());
	for (auto &label : element.labels) {
		labels.push_back(&label);
	}
	absl::c_stable_sort(labels,
	                    [](auto *a, auto *b) { return a->name.GetIdentifierName() < b->name.GetIdentifierName(); });
	for (auto *label : labels) {
		if (label->name.empty() || label->name == element.alias) {
			if (labels.size() != 1) {
				absl::StrAppend(&result, " DEFAULT LABEL");
			}
		} else {
			absl::StrAppend(&result, " LABEL ", PropertyGraphIdentifier(label->name));
		}
		AppendPropertyGraphProperties(result, *label);
	}
}

void ElementsToString(std::string &result, const std::vector<PropertyGraphElement> &elements, PropertyGraphElementKind kind,
                      absl::FunctionRef<std::string(const PropertyGraphElement &)> table_name) {
	std::vector<const PropertyGraphElement *> selected;
	for (auto &element : elements) {
		if (element.kind == kind) {
			selected.push_back(&element);
		}
	}
	if (selected.empty()) {
		return;
	}
	absl::c_stable_sort(selected,
	                    [](auto *a, auto *b) { return a->alias.GetIdentifierName() < b->alias.GetIdentifierName(); });
	absl::StrAppend(&result, "\n    ", kind == PropertyGraphElementKind::VERTEX ? "VERTEX" : "EDGE", " TABLES (\n        ",
	                absl::StrJoin(selected, ",\n        ",
	                              [&](std::string *out, const PropertyGraphElement *element) {
		                              AppendElement(*out, *element, table_name(*element));
	                              }),
	                "\n    )");
}

} // namespace

void AppendPropertyGraphProperties(std::string &result, const PropertyGraphLabel &label) {
	if (label.all_columns) {
		absl::StrAppend(&result, " PROPERTIES ALL COLUMNS");
		return;
	}
	if (label.properties.empty()) {
		absl::StrAppend(&result, " NO PROPERTIES");
		return;
	}
	std::vector<const PropertyGraphProperty *> properties;
	properties.reserve(label.properties.size());
	for (auto &property : label.properties) {
		properties.push_back(&property);
	}
	absl::c_stable_sort(properties, [](auto *a, auto *b) {
		return a->name.GetIdentifierName() < b->name.GetIdentifierName();
	});
	absl::StrAppend(&result, " PROPERTIES (",
	                absl::StrJoin(properties, ", ",
	                              [](std::string *out, const PropertyGraphProperty *property) {
		                              absl::StrAppend(out, property->expression->ToString());
		                              if (!property->name.empty() && !IsBareColumn(*property)) {
			                              absl::StrAppend(out, " AS ", PropertyGraphIdentifier(property->name));
		                              }
	                              }),
	                ")");
}

void AppendPropertyGraphElement(std::string &result, const PropertyGraphElement &element) {
	AppendElement(result, element, DefaultTableName(element));
}

void AppendPropertyGraphElements(std::string &result, const std::vector<PropertyGraphElement> &elements,
                                 absl::FunctionRef<std::string(const PropertyGraphElement &)> table_name) {
	ElementsToString(result, elements, PropertyGraphElementKind::VERTEX, table_name);
	ElementsToString(result, elements, PropertyGraphElementKind::EDGE, table_name);
}

PropertyGraphProperty PropertyGraphProperty::Copy() const {
	return {.name = name, .expression = expression->Copy(), .type = type, .oid = oid};
}

PropertyGraphLabel PropertyGraphLabel::Copy() const {
	PropertyGraphLabel result{.name = name, .all_columns = all_columns, .oid = oid};
	result.properties.reserve(properties.size());
	for (auto &property : properties) {
		result.properties.push_back(property.Copy());
	}
	return result;
}

PropertyGraphElement PropertyGraphElement::Copy() const {
	PropertyGraphElement result{
	    .kind = kind,
	    .table = table,
	    .alias = alias,
	    .key = key,
	    .source = source,
	    .destination = destination,
	    .oid = oid,
	};
	result.labels.reserve(labels.size());
	for (auto &label : labels) {
		result.labels.push_back(label.Copy());
	}
	return result;
}

CreatePropertyGraphInfo::CreatePropertyGraphInfo()
    : CreateInfo(CatalogType::PROPERTY_GRAPH_ENTRY, Identifier::InvalidSchema()) {
}

std::unique_ptr<CreateInfo> CreatePropertyGraphInfo::Copy() const {
	auto result = std::make_unique<CreatePropertyGraphInfo>();
	CopyProperties(*result);
	result->elements.reserve(elements.size());
	for (auto &element : elements) {
		result->elements.push_back(element.Copy());
	}
	result->labels = labels;
	result->properties = properties;
	return std::move(result);
}

std::unique_ptr<AlterInfo> CreatePropertyGraphInfo::GetAlterInfo() const {
	return std::make_unique<ReplaceDefinitionInfo>(Copy());
}

std::string CreatePropertyGraphInfo::ToString() const {
	auto result = absl::StrCat(GetCreatePrefix("PROPERTY GRAPH"), QualifiedNameToString());
	AppendPropertyGraphElements(result, elements, DefaultTableName);
	absl::StrAppend(&result, ";");
	return result;
}

void CreatePropertyGraphInfo::StripCatalogQualification() {
	const auto &catalog = GetQualifiedName().Catalog();
	for (auto &element : elements) {
		if (element.table.Catalog() == catalog) {
			element.table.StripCatalog();
		}
	}
	CreateInfo::StripCatalogQualification();
}

} // namespace duckdb
