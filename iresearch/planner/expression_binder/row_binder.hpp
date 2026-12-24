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

#include "iresearch/planner/expression_binder.hpp"

namespace duckdb {

class RowBinder final : public ExpressionBinder {
 public:
  struct Clause {
    std::string_view one;
    std::string_view all;
  };

  RowBinder(Binder& binder, ClientContext& context, Clause clause)
    : ExpressionBinder{binder, context}, _clause{clause} {}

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
