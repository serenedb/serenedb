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
#include <utility>

#include "iresearch/common/enums/set_scope.hpp"
#include "iresearch/common/enums/set_type.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/parser/parsed_data/transaction_info.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/sql_statement.hpp"

namespace duckdb {

class SetStatement : public SQLStatement {
 public:
  static constexpr auto TYPE = StatementType::SET_STATEMENT;

  Identifier name;
  SetScope scope;
  SetType set_type;

 protected:
  SetStatement(Identifier name, SetScope scope, SetType set_type)
    : SQLStatement{TYPE},
      name{std::move(name)},
      scope{scope},
      set_type{set_type} {}
  SetStatement(const SetStatement&) = default;
};

class SetVariableStatement final : public SetStatement {
 public:
  SetVariableStatement(Identifier name, std::unique_ptr<ParsedExpression> value,
                       SetScope scope)
    : SetStatement{std::move(name), scope, SetType::SET},
      value{std::move(value)} {}
  SetVariableStatement(const SetVariableStatement& other)
    : SetStatement{other}, value{other.value->Copy()} {}

  std::unique_ptr<SQLStatement> Copy() const final {
    return std::make_unique<SetVariableStatement>(*this);
  }
  std::string ToString() const final;

  std::unique_ptr<ParsedExpression> value;
};

class SetTransactionStatement final : public SetStatement {
 public:
  SetTransactionStatement(const TransactionInfo& modes, SetScope scope)
    : SetStatement{{}, scope, SetType::TRANSACTION}, modes{modes} {}
  SetTransactionStatement(const SetTransactionStatement&) = default;

  std::unique_ptr<SQLStatement> Copy() const final {
    return std::make_unique<SetTransactionStatement>(*this);
  }
  std::string ToString() const final;

  TransactionInfo modes;
};

class ResetVariableStatement final : public SetStatement {
 public:
  ResetVariableStatement(Identifier name, SetScope scope, bool to_default)
    : SetStatement{std::move(name), scope, SetType::RESET},
      to_default{to_default} {}
  ResetVariableStatement(const ResetVariableStatement&) = default;

  std::unique_ptr<SQLStatement> Copy() const final {
    return std::make_unique<ResetVariableStatement>(*this);
  }
  std::string ToString() const final;

  bool to_default;
};

}  // namespace duckdb
