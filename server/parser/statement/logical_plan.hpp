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

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/parser/sql_statement.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

class LogicalPlanStatement final : public SQLStatement {
 public:
  static constexpr auto TYPE = StatementType::LOGICAL_PLAN_STATEMENT;

  explicit LogicalPlanStatement(std::unique_ptr<LogicalOperator> plan)
    : SQLStatement{TYPE}, plan{std::move(plan)} {}

  std::unique_ptr<SQLStatement> Copy() const final {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("a statement that holds a plan cannot be copied"));
  }
  std::string ToString() const final { return plan->ToString(); }

  std::unique_ptr<LogicalOperator> plan;
};

}  // namespace duckdb
