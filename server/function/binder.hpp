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

#include <absl/algorithm/container.h>

#include <memory>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/sort/order_type.hpp"
#include "server/catalog/object.hpp"
#include "server/function/aggregate_function.hpp"
#include "server/function/function.hpp"
#include "server/function/named_parameter_map.hpp"
#include "server/function/overloads.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/set.hpp"
#include "server/function/window_function.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/window.hpp"

namespace duckdb {

struct SortedAggregateStateOrder {
  idx_t column;
  OrderType order_type;
  OrderByNullType null_order;

  bool operator==(const SortedAggregateStateOrder&) const = default;
};

template<typename Function>
struct ResolvedFunction {
  Function function;
  std::unique_ptr<FunctionData> bind_data;
};

class FunctionBinder {
 public:
  explicit FunctionBinder(ClientContext& context) noexcept
    : _context{context} {}
  explicit FunctionBinder(Binder& binder) noexcept;

  template<typename T>
  optional_idx BindFunction(const Identifier& name,
                            const FunctionSet<T>& functions,
                            std::span<const LogicalType> arguments,
                            std::unique_ptr<irs::pg::SqlErrorData>& error,
                            Inference inference = Inference::None) const {
    return ChooseOverload(_context, name, functions, ArgumentTypesOf(arguments),
                          error, inference);
  }

  template<typename T>
  optional_idx BindFunction(
    const Identifier& name, const FunctionSet<T>& functions,
    const std::vector<std::unique_ptr<Expression>>& positional,
    const std::vector<std::pair<Identifier, std::unique_ptr<Expression>>>&
      named,
    std::vector<Value>& parameters, named_argument_map_t& named_parameters,
    std::unique_ptr<irs::pg::SqlErrorData>& error) const {
    ArgumentTypes arguments;
    arguments.reserve(positional.size() + named.size());
    for (const auto& argument : positional) {
      arguments.push_back(ArgumentTypeOf({}, *argument));
    }
    for (const auto& [argument_name, argument] : named) {
      if (absl::c_none_of(functions.functions, [&](const auto& function) {
            return TakesName(function->GetSignature(), argument_name);
          })) {
        ThrowUnknownParameter(name, FunctionsOf(functions), argument_name,
                              argument->GetQueryLocation());
      }
      arguments.push_back(ArgumentTypeOf(argument_name, *argument));
    }
    const auto chosen =
      ChooseOverload(_context, name, functions, arguments, error);
    if (chosen.IsValid()) {
      PlaceConstants(*functions.GetFunctionByOffset(chosen.GetIndex()),
                     positional, named, parameters, named_parameters);
    }
    return chosen;
  }

  static Value CastToParameterType(ClientContext& context, Value value,
                                   const LogicalType& type);
  static LogicalType KeepCollations(const LogicalType& from,
                                    const LogicalType& to);
  static void DropDomain(ClientContext& context,
                         std::unique_ptr<Expression>& argument);
  static std::vector<std::pair<Identifier, std::unique_ptr<Expression>>>
  WithNames(std::span<const FunctionArgument> arguments,
            std::vector<std::unique_ptr<Expression>> bound);

  std::unique_ptr<Expression> BindScalarFunction(
    std::string_view builtin, std::vector<std::unique_ptr<Expression>> children,
    std::unique_ptr<irs::pg::SqlErrorData>& error,
    bool is_operator = false) const;
  std::unique_ptr<Expression> BindScalarFunction(
    std::string_view builtin, std::vector<std::unique_ptr<Expression>> children,
    bool is_operator = false) const;
  std::unique_ptr<Expression> BindScalarFunction(
    const sdb::catalog::Object& function,
    std::vector<std::unique_ptr<Expression>> children,
    std::unique_ptr<irs::pg::SqlErrorData>& error,
    bool is_operator = false) const;
  std::unique_ptr<Expression> BindScalarFunction(
    const sdb::catalog::Object& function,
    std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> arguments,
    std::unique_ptr<irs::pg::SqlErrorData>& error,
    bool is_operator = false) const;
  std::unique_ptr<Expression> BindScalarFunction(
    std::shared_ptr<const ScalarFunction> function,
    std::vector<std::unique_ptr<Expression>> children,
    bool is_operator = false) const;
  std::unique_ptr<Expression> BindScalarFunction(
    const ScalarFunction& function,
    std::vector<std::unique_ptr<Expression>> children,
    bool is_operator = false) const {
    return BindScalarFunction(std::make_shared<const ScalarFunction>(function),
                              std::move(children), is_operator);
  }

  std::unique_ptr<BoundAggregateExpression> BindAggregateFunction(
    std::shared_ptr<const AggregateFunction> function,
    std::vector<std::unique_ptr<Expression>> children,
    std::unique_ptr<Expression> filter = nullptr,
    AggregateType type = AggregateType::NON_DISTINCT) const;
  std::unique_ptr<BoundAggregateExpression> BindAggregateFunction(
    const AggregateFunction& function,
    std::vector<std::unique_ptr<Expression>> children,
    std::unique_ptr<Expression> filter = nullptr,
    AggregateType type = AggregateType::NON_DISTINCT) const {
    return BindAggregateFunction(
      std::make_shared<const AggregateFunction>(function), std::move(children),
      std::move(filter), type);
  }
  std::unique_ptr<BoundAggregateExpression> BindAggregateFunction(
    const sdb::catalog::Object& function,
    std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> arguments,
    std::unique_ptr<irs::pg::SqlErrorData>& error,
    std::unique_ptr<Expression> filter = nullptr,
    AggregateType type = AggregateType::NON_DISTINCT) const;

  std::unique_ptr<BoundAggregateExpression> BindFirst(
    std::unique_ptr<Expression> value) const;

  std::unique_ptr<BoundWindowExpression> BindWindowFunction(
    const WindowFunction& function,
    std::vector<std::unique_ptr<Expression>> children,
    const std::vector<LogicalType>& order_types,
    const std::vector<LogicalType>& argument_order_types) const;
  std::unique_ptr<BoundWindowExpression> BindWindowFunction(
    const sdb::catalog::Object& function,
    std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> arguments,
    std::unique_ptr<irs::pg::SqlErrorData>& error,
    const std::vector<LogicalType>& order_types,
    const std::vector<LogicalType>& argument_order_types) const;
  std::unique_ptr<Expression> BindScalarWindowFunction(
    BoundWindowExpression& window,
    const std::vector<LogicalType>& input_types) const;

  ResolvedFunction<BoundScalarFunction> ResolveFunction(
    std::shared_ptr<const ScalarFunction> function,
    std::vector<std::unique_ptr<Expression>>& arguments,
    std::span<const Identifier> names = {}) const;
  ResolvedFunction<BoundAggregateFunction> ResolveFunction(
    std::shared_ptr<const AggregateFunction> function,
    std::vector<std::unique_ptr<Expression>>& arguments,
    std::span<const Identifier> names = {}) const;

  static void BindSortedAggregate(
    ClientContext& context, BoundAggregateExpression& expr,
    std::span<const std::unique_ptr<Expression>> groups,
    optional_ptr<std::vector<GroupingSet>> grouping_sets);
  static void BindSortedAggregate(ClientContext& context,
                                  BoundWindowExpression& expr);
  static LogicalType SortedAggregateBufferType(
    std::span<const LogicalType> columns);
  static void GetSortedAggregateStateLayout(
    const BoundAggregateExpression& expr, LogicalType& buffer_struct,
    std::vector<SortedAggregateStateOrder>& orders, idx_t& argument_count);
  static ResolvedFunction<AggregateFunction> BindSortedAggregateState(
    ClientContext& context, const BoundAggregateFunction& inner_function,
    std::unique_ptr<FunctionData> inner_bind_info,
    const LogicalType& buffer_struct,
    const std::vector<SortedAggregateStateOrder>& orders, idx_t argument_count);

 private:
  void PlaceConstants(
    const SimpleFunction& function,
    const std::vector<std::unique_ptr<Expression>>& positional,
    const std::vector<std::pair<Identifier, std::unique_ptr<Expression>>>&
      named,
    std::vector<Value>& parameters,
    named_argument_map_t& named_parameters) const;

  ClientContext& _context;
  optional_ptr<Binder> _binder;
};

}  // namespace duckdb
