////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <memory>
#include <span>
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
    ClientContext& context, std::span<const LogicalType> arguments) const;

  void SetFallible() {
    ApplyToFunctions([](ScalarFunction& function) { function.SetFallible(); });
  }
  void SetArgProperties(idx_t argument, ArgProperties properties) {
    ApplyToFunctions([&](ScalarFunction& function) {
      function.SetArgProperties(argument, properties);
    });
  }
  void SetArgProperties(const std::vector<ArgProperties>& properties) {
    ApplyToFunctions(
      [&](ScalarFunction& function) { function.SetArgProperties(properties); });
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
    ClientContext& context, std::span<const LogicalType> arguments) const;
};

class WindowFunctionSet : public FunctionSet<WindowFunction> {
 public:
  using FunctionSet::FunctionSet;

  std::shared_ptr<const WindowFunction> GetFunctionByArguments(
    ClientContext& context, std::span<const LogicalType> arguments) const;
};

class TableFunctionSet : public FunctionSet<TableFunction> {
 public:
  using FunctionSet::FunctionSet;

  std::shared_ptr<const TableFunction> GetFunctionByArguments(
    ClientContext& context, std::span<const LogicalType> arguments) const;
};

class PragmaFunctionSet : public FunctionSet<PragmaFunction> {
 public:
  using FunctionSet::FunctionSet;
};

}  // namespace duckdb
