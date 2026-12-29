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
#include <span>
#include <string_view>

#include "iresearch/utils/helper.hpp"
#include "server/catalog/oid.hpp"

namespace duckdb {

struct LogicalType;
struct FunctionData;
class BindScalarFunctionInput;
class BindAggregateFunctionInput;
class BindWindowFunctionInput;

typedef std::unique_ptr<FunctionData> (*bind_scalar_function_t)(
  BindScalarFunctionInput& input);
typedef std::unique_ptr<FunctionData> (*bind_aggregate_function_t)(
  BindAggregateFunctionInput& input);

struct GeoTypes {
  static LogicalType ENUM(sdb::catalog::Oid oid, std::string_view name,
                          std::span<const std::string_view> members);

  static std::unique_ptr<FunctionData> PropagateCRS(
    BindScalarFunctionInput& input);
  static std::unique_ptr<FunctionData> PropagateCRS(
    BindAggregateFunctionInput& input);
  static std::unique_ptr<FunctionData> PropagateCRS(
    BindWindowFunctionInput& input);

  template<bind_scalar_function_t BIND>
  static std::unique_ptr<FunctionData> PropagateCRS(
    BindScalarFunctionInput& input) {
    PropagateCRS(input);
    return BIND(input);
  }

  template<bind_aggregate_function_t BIND>
  static std::unique_ptr<FunctionData> PropagateCRS(
    BindAggregateFunctionInput& input) {
    PropagateCRS(input);
    return BIND(input);
  }
};

}  // namespace duckdb
