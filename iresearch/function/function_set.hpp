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

#include "iresearch/function/aggregate_function.hpp"
#include "iresearch/function/arg_properties.hpp"
#include "iresearch/function/function_set_base.hpp"
#include "iresearch/function/pragma_function.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/function/window_function.hpp"

namespace duckdb {

class ScalarFunctionSet : public FunctionSet<ScalarFunction> {
 public:
  using FunctionSet::FunctionSet;

  std::shared_ptr<const ScalarFunction> GetFunctionByArguments(
    ClientContext& context, const std::vector<LogicalType>& arguments) const;

  void SetFallible() {
    ApplyToFunctions([](ScalarFunction& function) { function.SetFallible(); });
  }
  void SetArgProperties(idx_t argument, ArgProperties properties) {
    ApplyToFunctions([&](ScalarFunction& function) {
      function.SetArgProperties(argument, properties);
    });
  }
  void SetArgProperties(const std::vector<ArgProperties>& properties) {
    ApplyToFunctions([&](ScalarFunction& function) {
      function.SetArgProperties(properties);
    });
  }
  void SetUnaryArgProperties(ArgProperties properties) {
    ApplyToFunctions([&](ScalarFunction& function) {
      function.SetUnaryArgProperties(properties);
    });
  }
};

class AggregateFunctionSet : public FunctionSet<AggregateFunction> {
 public:
  using FunctionSet::FunctionSet;

  std::shared_ptr<const AggregateFunction> GetFunctionByArguments(
    ClientContext& context, const std::vector<LogicalType>& arguments) const;
};

class WindowFunctionSet : public FunctionSet<WindowFunction> {
 public:
  using FunctionSet::FunctionSet;

  std::shared_ptr<const WindowFunction> GetFunctionByArguments(
    ClientContext& context, const std::vector<LogicalType>& arguments) const;
};

class TableFunctionSet : public FunctionSet<TableFunction> {
 public:
  using FunctionSet::FunctionSet;

  std::shared_ptr<const TableFunction> GetFunctionByArguments(
    ClientContext& context, const std::vector<LogicalType>& arguments) const;
};

class PragmaFunctionSet : public FunctionSet<PragmaFunction> {
 public:
  using FunctionSet::FunctionSet;
};

}  // namespace duckdb
