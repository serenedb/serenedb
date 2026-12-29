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
#include <initializer_list>
#include <string_view>

#include "server/function/builtin/loader.hpp"

namespace duckdb {

enum class GraphFunctionKind : uint8_t {
  VERTEX,
  EDGE,
  GRAPH,
  PAIR,
  PATH,
};

enum class GraphInputKind : uint8_t {
  CONDITION,
  REQUIRED_CONDITION,
  PROPERTY,
};

struct GraphFunctionInput {
  std::string_view name;
  GraphInputKind kind = GraphInputKind::CONDITION;
  std::string_view type;
};

struct GraphFunctionResult {
  static constexpr std::string_view kVertex = "vertex";
  static constexpr std::string_view kEdge = "edge";

  bool IsElement() const noexcept { return type == kVertex || type == kEdge; }
  std::string_view Column() const noexcept {
    return column.empty() ? name : column;
  }

  std::string_view name;
  std::string_view type;
  std::string_view column;
};

struct GraphFunction {
  bool GivesProperties() const noexcept {
    return kind == GraphFunctionKind::VERTEX || kind == GraphFunctionKind::EDGE;
  }

  std::string_view name;
  GraphFunctionKind kind;
  std::initializer_list<GraphFunctionInput> inputs;
  std::initializer_list<MacroParameter> parameters;
  std::initializer_list<GraphFunctionResult> results;
  bool weighted = false;
  bool asks_if_weighted = false;
  std::string_view description;
  std::string_view query;
};

void RegisterCentrality(BuiltinFunctions& builtins);
void RegisterCommunities(BuiltinFunctions& builtins);
void RegisterGraphPaths(BuiltinFunctions& builtins);
void RegisterGraphStructure(BuiltinFunctions& builtins);
void RegisterVertexSimilarity(BuiltinFunctions& builtins);
void RegisterGenerators(BuiltinFunctions& builtins);

}  // namespace duckdb
