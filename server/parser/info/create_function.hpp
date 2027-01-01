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

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "server/catalog/definition.hpp"
#include "server/parser/info/create.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/query_node.hpp"

namespace duckdb {

struct ParsedParameter {
  Identifier name;
  std::optional<LogicalType> type;
  std::shared_ptr<const ParsedExpression> default_value;
  sdb::catalog::Parameter::Mode mode = sdb::catalog::Parameter::Mode::In;
};

struct ParsedResultColumn {
  Identifier name;
  LogicalType type;
};

struct FunctionAttributes {
  std::string Flags() const;
  std::string SearchPath() const;
  std::string ToString() const { return absl::StrCat(Flags(), SearchPath()); }

  std::optional<sdb::catalog::FunctionDefinition::Volatility> volatility;
  std::optional<bool> strict;
  std::optional<bool> cost;
  std::optional<bool> rows;
  std::optional<bool> parallel;
  std::optional<bool> leakproof;
  std::optional<bool> security_definer;
  bool current_search_path = false;
  bool reset_search_path = false;
  std::optional<std::string> search_path;
};

struct ParsedFunction {
  using Type = sdb::catalog::FunctionDefinition::Type;

  std::string Arguments(Type type, std::string_view before_default) const;
  std::string Returns() const;
  std::string ToString(Type type) const;

  std::vector<ParsedParameter> parameters;
  std::vector<ParsedResultColumn> result;
  std::variant<std::string, std::shared_ptr<const ParsedExpression>,
               std::vector<std::shared_ptr<const QueryNode>>>
    body;
  FunctionAttributes attributes;
  bool returns_set = false;
  bool returns_table = false;
};

struct CreateFunctionInfo final
  : CreateInfoOf<CreateFunctionInfo, sdb::catalog::Kind::Function> {
  std::string ToString() const final;

  sdb::catalog::FunctionDefinition::Type type =
    sdb::catalog::FunctionDefinition::Type::Function;
  std::vector<ParsedFunction> overloads;
};

}  // namespace duckdb
