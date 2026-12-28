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
#include <string_view>
#include <vector>

#include "catalog/object.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/function/aggregate_function.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/function/window_function.hpp"
#include "iresearch/planner/expression.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"

namespace duckdb {

const sdb::catalog::Object* BuiltinOf(const BoundScalarFunction& function);
const sdb::catalog::Object* BuiltinOf(const BoundTableFunction& function);

std::shared_ptr<const ScalarFunction> GetBuiltinScalarFunction(
  ClientContext& context, std::string_view name,
  std::span<const LogicalType> arguments);
std::shared_ptr<const AggregateFunction> GetBuiltinAggregateFunction(
  ClientContext& context, std::string_view name,
  std::span<const LogicalType> arguments);
std::shared_ptr<const AggregateFunction> TryGetBuiltinAggregateFunction(
  ClientContext& context, std::string_view name,
  std::span<const LogicalType> arguments);
std::shared_ptr<const WindowFunction> GetBuiltinWindowFunction(
  ClientContext& context, std::string_view name,
  std::span<const LogicalType> arguments);

std::unique_ptr<Expression> BindBuiltinScalarExpression(
  ClientContext& context, std::string_view name,
  std::vector<std::unique_ptr<Expression>> children);
std::unique_ptr<BoundFunctionExpression> BindBuiltinScalarFunction(
  ClientContext& context, std::string_view name,
  std::vector<std::unique_ptr<Expression>> children);
std::unique_ptr<BoundAggregateExpression> BindBuiltinAggregate(
  ClientContext& context, std::string_view name,
  std::vector<std::unique_ptr<Expression>> children,
  std::unique_ptr<Expression> filter = nullptr,
  AggregateType type = AggregateType::NON_DISTINCT);

}  // namespace duckdb
