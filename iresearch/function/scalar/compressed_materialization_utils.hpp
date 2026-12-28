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

#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/function/function_set.hpp"

namespace duckdb {

enum class CMExpressionType : uint8_t {
  NONE,
  CAST,
  COMPRESS,
  DECOMPRESS,
};

struct CMUtils {
  //! The types we compress integral types to
  static const std::vector<LogicalType> IntegralTypes();
  //! The types we compress strings to
  static const std::vector<LogicalType> StringTypes();

  static std::unique_ptr<FunctionData> Bind(BindScalarFunctionInput& input);
  static CMExpressionType GetExpressionType(
    const BoundFunctionExpression& expression);
  static CMExpressionType GetExpressionType(const Expression& expression);
  //! The input wrapped by a compressed materialization expression, or nullptr
  //! for any other expression
  static optional_ptr<const Expression> GetWrappedInput(
    const Expression& expression);
  static void MarkCast(BoundFunctionExpression& expression);
  static void RemoveCompression(std::unique_ptr<Expression>& expr);

 private:
  static CMExpressionType GetIntegralType(const BoundScalarFunction& function);
  static CMExpressionType GetStringType(const BoundScalarFunction& function);
  static CMExpressionType GetGeometryType(const BoundScalarFunction& function);
};

struct CMIntegralCompressFun {
  static ScalarFunction GetFunction(const LogicalType& input_type,
                                    const LogicalType& result_type);
};

struct CMIntegralDecompressFun {
  static ScalarFunction GetFunction(const LogicalType& input_type,
                                    const LogicalType& result_type);
};

struct CMStringCompressFun {
  static ScalarFunction GetFunction(const LogicalType& result_type);
};

struct CMStringDecompressFun {
  static ScalarFunction GetFunction(const LogicalType& input_type);
};

struct CMGeometryPointCompressFun {
  static ScalarFunction GetFunction();
};

struct CMGeometryPointDecompressFun {
  static ScalarFunction GetFunction();
};

}  // namespace duckdb
