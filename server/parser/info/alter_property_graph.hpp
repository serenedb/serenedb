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
#include <string>
#include <vector>

#include "iresearch/types/name/identifier.hpp"
#include "server/parser/info/alter.hpp"
#include "server/parser/info/create_property_graph.hpp"

namespace duckdb {

enum class AlterPropertyGraphAction : uint8_t {
  ADD_ELEMENTS = 1,
  DROP_ELEMENTS = 2,
  ADD_LABELS = 3,
  DROP_LABEL = 4,
  ADD_PROPERTIES = 5,
  DROP_PROPERTIES = 6,
};

struct AlterPropertyGraphInfo final
  : AlterInfoOf<AlterPropertyGraphInfo, AlterType::PropertyGraph> {
  std::string ToString() const final;

  AlterTarget target{.type = ObjectType::PropertyGraph};
  AlterPropertyGraphAction action = AlterPropertyGraphAction::ADD_ELEMENTS;
  PropertyGraphElementKind element_kind = PropertyGraphElementKind::VERTEX;
  Identifier element;
  Identifier label;
  std::vector<PropertyGraphElement> elements;
  std::vector<PropertyGraphLabel> labels;
  std::vector<PropertyGraphProperty> properties;
  std::vector<Identifier> names;
  bool cascade = false;
};

}  // namespace duckdb
