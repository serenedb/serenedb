////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "server/parser/info/create_property_graph.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <magic_enum/magic_enum.hpp>
#include <string_view>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/columnref.hpp"

namespace duckdb {
namespace {

bool IsBareColumn(const PropertyGraphProperty& property) {
  if (property.expression->GetExpressionClass() !=
      ExpressionClass::COLUMN_REF) {
    return false;
  }
  const auto& column = downCast<ColumnRefExpression>(*property.expression);
  return !column.IsQualified() && column.GetColumnName() == property.name;
}

void AppendEndpoint(std::string& result, std::string_view clause,
                    const PropertyGraphEndpoint& endpoint) {
  const auto vertex = SQLIdentifier::ToString(endpoint.vertex);
  if (endpoint.key.empty()) {
    absl::StrAppend(&result, " ", clause, " ", vertex);
    return;
  }
  absl::StrAppend(
    &result, " ", clause, " KEY (",
    absl::StrJoin(endpoint.key, ", ", SQLIdentifierFormatter{}),
    ") REFERENCES ", vertex, " (",
    absl::StrJoin(endpoint.references, ", ", SQLIdentifierFormatter{}), ")");
}

}  // namespace

std::vector<const PropertyGraphElement*> ElementsOfKind(
  std::span<const PropertyGraphElement> elements,
  PropertyGraphElementKind kind) {
  std::vector<const PropertyGraphElement*> selected;
  for (const auto& element : elements) {
    if (element.kind == kind) {
      selected.push_back(&element);
    }
  }
  return selected;
}

void AppendPropertyGraphElement(std::string* out,
                                const PropertyGraphElement* element) {
  absl::StrAppend(out, element->table.ToString());
  if (element->alias != element->table.name) {
    absl::StrAppend(out, " AS ", SQLIdentifier::ToString(element->alias));
  }
  if (!element->key.empty()) {
    absl::StrAppend(out, " KEY (",
                    absl::StrJoin(element->key, ", ", SQLIdentifierFormatter{}),
                    ")");
  }
  if (element->kind == PropertyGraphElementKind::EDGE) {
    AppendEndpoint(*out, "SOURCE", element->source);
    AppendEndpoint(*out, "DESTINATION", element->destination);
  }
  std::vector<const PropertyGraphLabel*> labels;
  labels.reserve(element->labels.size());
  for (const auto& label : element->labels) {
    labels.push_back(&label);
  }
  absl::c_stable_sort(labels, [](const auto* a, const auto* b) {
    return a->name.GetIdentifierName() < b->name.GetIdentifierName();
  });
  for (const auto* label : labels) {
    if (label->name.empty() || label->name == element->alias) {
      if (labels.size() != 1) {
        absl::StrAppend(out, " DEFAULT LABEL");
      }
    } else {
      absl::StrAppend(out, " LABEL ", SQLIdentifier::ToString(label->name));
    }
    AppendPropertyGraphProperties(*out, *label);
  }
}

void AppendPropertyGraphProperties(std::string& result,
                                   const PropertyGraphLabel& label) {
  if (label.all_columns) {
    absl::StrAppend(&result, " PROPERTIES ALL COLUMNS");
    return;
  }
  if (label.properties.empty()) {
    absl::StrAppend(&result, " NO PROPERTIES");
    return;
  }
  std::vector<const PropertyGraphProperty*> properties;
  properties.reserve(label.properties.size());
  for (const auto& property : label.properties) {
    properties.push_back(&property);
  }
  absl::c_stable_sort(properties, [](const auto* a, const auto* b) {
    return a->name.GetIdentifierName() < b->name.GetIdentifierName();
  });
  absl::StrAppend(
    &result, " PROPERTIES (",
    absl::StrJoin(properties, ", ",
                  [](std::string* out, const PropertyGraphProperty* property) {
                    absl::StrAppend(out, property->expression->ToString());
                    if (!property->name.empty() && !IsBareColumn(*property)) {
                      absl::StrAppend(out, " AS ",
                                      SQLIdentifier::ToString(property->name));
                    }
                  }),
    ")");
}

std::string CreatePropertyGraphInfo::ToString() const {
  auto result = Head("PROPERTY GRAPH");
  for (const auto kind : magic_enum::enum_values<PropertyGraphElementKind>()) {
    auto selected = ElementsOfKind(elements, kind);
    if (selected.empty()) {
      continue;
    }
    absl::c_stable_sort(selected, [](const auto* a, const auto* b) {
      return a->alias.GetIdentifierName() < b->alias.GetIdentifierName();
    });
    absl::StrAppend(
      &result, "\n    ", magic_enum::enum_name(kind), " TABLES (\n        ",
      absl::StrJoin(selected, ",\n        ", AppendPropertyGraphElement),
      "\n    )");
  }
  absl::StrAppend(&result, ";");
  return result;
}

}  // namespace duckdb
