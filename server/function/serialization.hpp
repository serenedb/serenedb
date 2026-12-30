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
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "server/function/aggregate_function.hpp"
#include "server/function/binder.hpp"
#include "server/function/function.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/table_function.hpp"
#include "server/function/window_function.hpp"
#include "server/planner/expression/expression.hpp"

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

//! Reads a function that binds nothing but its return type
std::unique_ptr<FunctionData> TakeReturnType(Deserializer& deserializer,
                                             BoundScalarFunction& function);

ResolvedFunction<BoundScalarFunction> ReadScalarFunction(
  Deserializer& deserializer,
  std::vector<std::unique_ptr<Expression>>& arguments,
  const LogicalType& return_type);
ResolvedFunction<BoundAggregateFunction> ReadAggregateFunction(
  Deserializer& deserializer,
  std::vector<std::unique_ptr<Expression>>& arguments,
  const LogicalType& return_type);

}  // namespace duckdb
