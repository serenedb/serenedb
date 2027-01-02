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
#include <span>
#include <utility>
#include <vector>

#include "server/execution/plan/generator.hpp"
#include "server/execution/projection/projection.hpp"
#include "server/function/aggregate_function.hpp"
#include "server/planner/expression/aggregate_key.hpp"
#include "server/planner/expression/reference.hpp"

namespace duckdb {

inline void TakeVolatileAggregateKey(
  ClientContext& context, const BoundAggregateFunction& function,
  std::span<std::unique_ptr<Expression>> arguments, idx_t first_column,
  std::vector<std::unique_ptr<Expression>>& keys) {
  if (auto* key = VolatileAggregateKey(function, arguments)) {
    auto& value = arguments.front();
    auto ref = std::make_unique<BoundReferenceExpression>(
      value->GetReturnType(), first_column + keys.size());
    *key = BindAggregateKey(context, function, *ref);
    keys.push_back(std::exchange(value, std::move(ref)));
  }
}

inline PhysicalOperator& ProjectVolatileKeys(
  PhysicalPlanGenerator& generator, PhysicalOperator& input,
  std::vector<std::unique_ptr<Expression>> keys, idx_t cardinality) {
  if (keys.empty()) {
    return input;
  }
  std::vector<std::unique_ptr<Expression>> select_list;
  std::vector<LogicalType> types;
  select_list.reserve(input.types.size() + keys.size());
  types.reserve(input.types.size() + keys.size());
  for (const auto& type : input.types) {
    select_list.push_back(
      std::make_unique<BoundReferenceExpression>(type, types.size()));
    types.push_back(type);
  }
  for (auto& key : keys) {
    types.push_back(key->GetReturnType());
    select_list.push_back(std::move(key));
  }
  auto& projection = generator.Make<PhysicalProjection>(
    std::move(types), std::move(select_list), cardinality);
  projection.children.push_back(input);
  return projection;
}

}  // namespace duckdb
