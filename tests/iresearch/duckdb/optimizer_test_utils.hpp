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

#include <iresearch/common/enums/logical_operator_type.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parser/parser.hpp>
#include <iresearch/planner/logical_operator.hpp>
#include <iresearch/planner/planner.hpp>
#include <memory>
#include <string_view>
#include <utility>

#include "tests_shared.hpp"

namespace tests {

inline duckdb::LogicalOperator* FindOperator(duckdb::LogicalOperator& op,
                                             duckdb::LogicalOperatorType type) {
  if (op.type == type) {
    return &op;
  }
  for (auto& child : op.children) {
    if (auto* result = FindOperator(*child, type)) {
      return result;
    }
  }
  return nullptr;
}

inline std::unique_ptr<duckdb::LogicalOperator> PlanQuery(
  duckdb::ClientContext& context, std::string_view sql) {
  duckdb::Parser parser{context};
  parser.ParseQuery(sql);
  if (parser.statements.size() != 1) {
    ADD_FAILURE() << "Expected one SQL statement, got "
                  << parser.statements.size();
    return {};
  }
  duckdb::Planner planner{context};
  planner.CreatePlan(std::move(parser.statements[0]));
  return std::move(planner.plan);
}

}  // namespace tests
