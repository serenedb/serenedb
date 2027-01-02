////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <memory>

#include "server/function/aggregate_function.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/window_function.hpp"

namespace duckdb {

struct GeoTypes {
  static std::unique_ptr<FunctionData> PropagateCRS(
    BindScalarFunctionInput& input);
  static std::unique_ptr<FunctionData> PropagateCRS(
    BindAggregateFunctionInput& input);
  static std::unique_ptr<FunctionData> PropagateCRS(
    BindWindowFunctionInput& input);
};

}  // namespace duckdb
