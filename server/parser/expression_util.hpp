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

#include <vector>

#include "server/parser/base_expression.hpp"
#include "server/parser/tree_delete.hpp"

namespace duckdb {

class Expression;

class ExpressionUtil {
 public:
  //! ListEquals: check if a list of two expressions is equal (order is
  //! important)
  static bool ListEquals(const std::vector<std::unique_ptr<Expression>>& a,
                         const std::vector<std::unique_ptr<Expression>>& b);
  static bool SetEquals(const std::vector<std::unique_ptr<Expression>>& a,
                        const std::vector<std::unique_ptr<Expression>>& b);
};

}  // namespace duckdb
