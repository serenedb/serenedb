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

#pragma once

#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include "iresearch/types/name/identifier.hpp"
#include "server/parser/info/create.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/qualified_name.hpp"

namespace duckdb {

enum class PropertyGraphElementKind : uint8_t {
  VERTEX = 1,
  EDGE = 2,
};

struct PropertyGraphProperty {
  Identifier name;
  std::shared_ptr<const ParsedExpression> expression;
};

struct PropertyGraphLabel {
  Identifier name;
  bool all_columns = true;
  std::vector<PropertyGraphProperty> properties;
};

struct PropertyGraphEndpoint {
  Identifier vertex;
  std::vector<Identifier> key;
  std::vector<Identifier> references;
};

struct PropertyGraphElement {
  PropertyGraphElementKind kind = PropertyGraphElementKind::VERTEX;
  QualifiedName table;
  Identifier alias;
  std::vector<Identifier> key;
  PropertyGraphEndpoint source;
  PropertyGraphEndpoint destination;
  std::vector<PropertyGraphLabel> labels;
};

std::vector<const PropertyGraphElement*> ElementsOfKind(
  std::span<const PropertyGraphElement> elements,
  PropertyGraphElementKind kind);
void AppendPropertyGraphElement(std::string* out,
                                const PropertyGraphElement* element);
void AppendPropertyGraphProperties(std::string& result,
                                   const PropertyGraphLabel& label);

struct CreatePropertyGraphInfo final
  : CreateInfoOf<CreatePropertyGraphInfo, sdb::catalog::Kind::PropertyGraph> {
  std::string ToString() const final;

  std::vector<PropertyGraphElement> elements;
};

}  // namespace duckdb
