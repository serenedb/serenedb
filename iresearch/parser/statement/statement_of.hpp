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

#include "iresearch/common/enums/statement_type.hpp"
#include "iresearch/parser/sql_statement.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

template<typename Statement, StatementType T>
class StatementOf : public SQLStatement {
 public:
  static constexpr StatementType TYPE = T;

  StatementOf() : SQLStatement{T} {}

  std::unique_ptr<SQLStatement> Copy() const final {
    return std::make_unique<Statement>(static_cast<const Statement&>(*this));
  }
};

template<typename Statement, StatementType T, typename Node>
class WriteStatementOf : public StatementOf<Statement, T> {
 public:
  WriteStatementOf() : node{std::make_unique<Node>()} {}
  WriteStatementOf(const WriteStatementOf& other)
    : StatementOf<Statement, T>{other},
      node{irs::utils::downCast<Node>(other.node->Copy())} {}

  std::string ToString() const final { return node->ToString(); }

  std::unique_ptr<Node> node;
};

}  // namespace duckdb
