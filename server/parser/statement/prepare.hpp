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

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "server/parser/statement/statement_of.hpp"

namespace duckdb {

class PrepareStatement final
  : public StatementOf<PrepareStatement, StatementType::PREPARE_STATEMENT> {
 public:
  PrepareStatement() = default;
  PrepareStatement(const PrepareStatement& other)
    : StatementOf{other},
      statement{other.statement->Copy()},
      name{other.name},
      parameter_type_hints{other.parameter_type_hints} {}

  std::string ToString() const final;

  std::unique_ptr<SQLStatement> statement;
  Identifier name;
  identifier_map_t<LogicalType> parameter_type_hints;
};

bool IsPrepareableStatement(StatementType type);

}  // namespace duckdb
