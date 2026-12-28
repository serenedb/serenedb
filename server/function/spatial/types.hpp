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

class BuiltinFunctions;
struct LogicalType;
struct FunctionData;
class ScalarFunction;
class AggregateFunction;
class ClientContext;
class Expression;
class BindScalarFunctionInput;
class BindAggregateFunctionInput;

typedef std::unique_ptr<FunctionData> (*bind_scalar_function_t)(
  BindScalarFunctionInput& input);
typedef std::unique_ptr<FunctionData> (*bind_aggregate_function_t)(
  BindAggregateFunctionInput& input);

struct GeoTypes {
  static LogicalType POINT_2D();
  static LogicalType POINT_3D();
  static LogicalType POINT_4D();
  static LogicalType LINESTRING_2D();
  static LogicalType LINESTRING_3D();
  static LogicalType POLYGON_2D();
  static LogicalType POLYGON_3D();
  static LogicalType BOX_2D();
  static LogicalType BOX_2DF();

  static void Register(BuiltinFunctions& loader);

  static LogicalType ENUM(sdb::catalog::Oid oid, std::string_view name,
                          std::span<const std::string_view> members);

  static std::unique_ptr<FunctionData> PropagateCRS(
    BindScalarFunctionInput& input);
  static std::unique_ptr<FunctionData> PropagateCRS(
    BindAggregateFunctionInput& input);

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
