#include "iresearch/parser/parsed_data/alter_property_graph_info.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {
namespace {

std::string_view KindKeyword(PropertyGraphElementKind kind) {
	return kind == PropertyGraphElementKind::VERTEX ? "VERTEX" : "EDGE";
}

void AppendElements(string &result, const vector<PropertyGraphElement> &elements, PropertyGraphElementKind kind) {
	vector<const PropertyGraphElement *> selected;
	for (auto &element : elements) {
		if (element.kind == kind) {
			selected.push_back(&element);
		}
	}
	if (selected.empty()) {
		return;
	}
	absl::StrAppend(&result, " ADD ", KindKeyword(kind), " TABLES (",
	                absl::StrJoin(selected, ", ",
	                              [](string *out, const PropertyGraphElement *element) {
		                              AppendPropertyGraphElement(*out, *element);
	                              }),
	                ")");
}

} // namespace

AlterPropertyGraphInfo::AlterPropertyGraphInfo()
    : AlterInfo(AlterType::ALTER_PROPERTY_GRAPH), action(AlterPropertyGraphAction::ADD_ELEMENTS) {
}

AlterPropertyGraphInfo::AlterPropertyGraphInfo(AlterPropertyGraphAction action, AlterEntryData data)
    : AlterInfo(AlterType::ALTER_PROPERTY_GRAPH, std::move(data.qualified_name), data.if_not_found), action(action) {
}

unique_ptr<AlterInfo> AlterPropertyGraphInfo::Copy() const {
	auto result = make_uniq<AlterPropertyGraphInfo>(action, GetAlterEntryData());
	result->element_kind = element_kind;
	result->element = element;
	result->label = label;
	result->elements.reserve(elements.size());
	for (auto &element_def : elements) {
		result->elements.push_back(element_def.Copy());
	}
	result->labels.reserve(labels.size());
	for (auto &label_def : labels) {
		result->labels.push_back(label_def.Copy());
	}
	result->properties.reserve(properties.size());
	for (auto &property : properties) {
		result->properties.push_back(property.Copy());
	}
	result->names = names;
	result->cascade = cascade;
	result->new_name = new_name;
	if (definition) {
		result->definition = definition->Copy();
	}
	return std::move(result);
}

string AlterPropertyGraphInfo::ToString() const {
	auto result = absl::StrCat("ALTER PROPERTY GRAPH ", GetQualifiedName().ToString());
	const auto behavior = cascade ? " CASCADE" : "";
	switch (action) {
	case AlterPropertyGraphAction::ADD_ELEMENTS:
		AppendElements(result, elements, PropertyGraphElementKind::VERTEX);
		AppendElements(result, elements, PropertyGraphElementKind::EDGE);
		break;
	case AlterPropertyGraphAction::DROP_ELEMENTS:
		absl::StrAppend(&result, " DROP ", KindKeyword(element_kind), " TABLES (", PropertyGraphIdentifierList(names), ")", behavior);
		break;
	case AlterPropertyGraphAction::ADD_LABELS:
		absl::StrAppend(&result, " ALTER ", KindKeyword(element_kind), " TABLE ", PropertyGraphIdentifier(element));
		for (auto &label_def : labels) {
			absl::StrAppend(&result, " ADD LABEL ", PropertyGraphIdentifier(label_def.name));
			AppendPropertyGraphProperties(result, label_def);
		}
		break;
	case AlterPropertyGraphAction::DROP_LABEL:
		absl::StrAppend(&result, " ALTER ", KindKeyword(element_kind), " TABLE ", PropertyGraphIdentifier(element), " DROP LABEL ",
		                PropertyGraphIdentifier(label), behavior);
		break;
	case AlterPropertyGraphAction::ADD_PROPERTIES: {
		absl::StrAppend(&result, " ALTER ", KindKeyword(element_kind), " TABLE ", PropertyGraphIdentifier(element), " ALTER LABEL ",
		                PropertyGraphIdentifier(label), " ADD");
		PropertyGraphLabel added{.all_columns = false};
		for (auto &property : properties) {
			added.properties.push_back(property.Copy());
		}
		AppendPropertyGraphProperties(result, added);
		break;
	}
	case AlterPropertyGraphAction::DROP_PROPERTIES:
		absl::StrAppend(&result, " ALTER ", KindKeyword(element_kind), " TABLE ", PropertyGraphIdentifier(element), " ALTER LABEL ",
		                PropertyGraphIdentifier(label), " DROP PROPERTIES (", PropertyGraphIdentifierList(names), ")", behavior);
		break;
	case AlterPropertyGraphAction::RENAME:
		absl::StrAppend(&result, " RENAME TO ", PropertyGraphIdentifier(new_name));
		break;
	}
	absl::StrAppend(&result, ";");
	return result;
}

} // namespace duckdb
