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

#include <span>

#include "iresearch/parser/base_expression.hpp"

namespace duckdb {

class Expression;

class ExpressionUtil {
 public:
  //! ListEquals: check if a list of two expressions is equal (order is
  //! important)
  static bool ListEquals(std::span<const std::unique_ptr<Expression>> a,
                         std::span<const std::unique_ptr<Expression>> b);
  static bool SetEquals(std::span<const std::unique_ptr<Expression>> a,
                        std::span<const std::unique_ptr<Expression>> b);
};

}  // namespace duckdb
