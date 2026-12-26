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
#include <vector>

#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/function/aggregate_function.hpp"
#include "iresearch/function/function.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/function/window_function.hpp"
#include "iresearch/planner/expression.hpp"

namespace duckdb {

void WriteFunction(Serializer& serializer, const BoundScalarFunction& function,
                   optional_ptr<FunctionData> bind_data);
void WriteFunction(Serializer& serializer,
                   const BoundAggregateFunction& function,
                   optional_ptr<FunctionData> bind_data);
void WriteFunction(Serializer& serializer, const BoundWindowFunction& function,
                   optional_ptr<FunctionData> bind_data);
void WriteFunction(Serializer& serializer, const BoundTableFunction& function,
                   optional_ptr<FunctionData> bind_data);

ResolvedFunction<BoundScalarFunction> ReadScalarFunction(
  Deserializer& deserializer,
  std::vector<std::unique_ptr<Expression>>& arguments,
  const LogicalType& return_type);
ResolvedFunction<BoundAggregateFunction> ReadAggregateFunction(
  Deserializer& deserializer,
  std::vector<std::unique_ptr<Expression>>& arguments,
  const LogicalType& return_type);

}  // namespace duckdb
