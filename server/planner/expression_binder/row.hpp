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
#include <string_view>

#include "server/catalog/object.hpp"
#include "server/catalog/scope.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {

class RowBinder final : public ExpressionBinder {
 public:
  struct Clause {
    std::string_view one;
    std::string_view all;
    bool stored;
  };

  static constexpr Clause kCheck{
    .one = "check constraint",
    .all = "check constraints",
    .stored = true,
  };
  static constexpr Clause kDefault{
    .one = "DEFAULT expression",
    .all = "DEFAULT expressions",
    .stored = true,
  };
  static constexpr Clause kGenerated{
    .one = "column generation expression",
    .all = "column generation expressions",
    .stored = true,
  };
  static constexpr Clause kIndex{
    .one = "index expressions",
    .all = "index expressions",
    .stored = true,
  };
  static constexpr Clause kProperty{
    .one = "property definition expression",
    .all = "property definition expressions",
    .stored = true,
  };
  static constexpr Clause kTransform{
    .one = "transform expression",
    .all = "transform expressions",
    .stored = false,
  };

  [[noreturn]] static void ThrowSystemColumn(std::string_view column,
                                             Clause clause);

  RowBinder(Binder& binder, ClientContext& context, Clause clause)
    : ExpressionBinder{binder, context}, _clause{clause} {}

  static std::unique_ptr<Expression> BindOfRow(
    ClientContext& context, const sdb::catalog::RunScope* scope,
    const sdb::catalog::Object& relation, const ParsedExpression& expression,
    const LogicalType& type, Clause clause);
  static std::unique_ptr<Expression> BindUnchecked(
    ClientContext& context, const sdb::catalog::Object& relation,
    const ParsedExpression& expression, const LogicalType& type, Clause clause);

  std::unique_ptr<Expression> BindOverRow(
    std::unique_ptr<ParsedExpression>& expression);

 protected:
  BindResult BindExpression(std::unique_ptr<ParsedExpression>& expression,
                            idx_t depth, bool root_expression) final;
  std::string UnsupportedAggregateMessage() final;

 private:
  Clause _clause;
};

}  // namespace duckdb
