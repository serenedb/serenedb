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
#include <string>

#include "iresearch/common/identifier.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/statement/statement_of.hpp"
#include "iresearch/planner/expression/bound_parameter_data.hpp"

namespace duckdb {

class ExecuteStatement final
  : public StatementOf<ExecuteStatement, StatementType::EXECUTE_STATEMENT> {
 public:
  ExecuteStatement() = default;
  ExecuteStatement(const ExecuteStatement& other);

  std::string ToString() const final;

  Identifier name;
  identifier_map_t<std::unique_ptr<ParsedExpression>> named_values;
  identifier_map_t<BoundParameterData> bound_values;
};

}  // namespace duckdb
