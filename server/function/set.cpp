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

#include "server/function/set.hpp"

#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "server/function/overloads.hpp"

namespace duckdb {
namespace {

template<typename T>
const std::shared_ptr<const T>& OverloadFor(
  ClientContext& context, const FunctionSet<T>& set,
  std::span<const LogicalType> arguments) {
  std::unique_ptr<irs::pg::SqlErrorData> error;
  const auto chosen =
    ChooseOverload(context, set.name, set, ArgumentTypesOf(arguments), error);
  if (!chosen.IsValid()) {
    irs::ThrowSqlError(std::move(*error));
  }
  return set.GetFunctionByOffset(chosen.GetIndex());
}

}  // namespace

std::shared_ptr<const ScalarFunction> ScalarFunctionSet::GetFunctionByArguments(
  ClientContext& context, std::span<const LogicalType> arguments) const {
  return OverloadFor(context, *this, arguments);
}

std::shared_ptr<const AggregateFunction>
AggregateFunctionSet::GetFunctionByArguments(
  ClientContext& context, std::span<const LogicalType> arguments) const {
  return OverloadFor(context, *this, arguments);
}

std::shared_ptr<const WindowFunction> WindowFunctionSet::GetFunctionByArguments(
  ClientContext& context, std::span<const LogicalType> arguments) const {
  return OverloadFor(context, *this, arguments);
}

std::shared_ptr<const TableFunction> TableFunctionSet::GetFunctionByArguments(
  ClientContext& context, std::span<const LogicalType> arguments) const {
  return OverloadFor(context, *this, arguments);
}

}  // namespace duckdb
