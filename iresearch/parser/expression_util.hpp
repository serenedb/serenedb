//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/expression_util.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/base_expression.hpp"
#include <vector>

namespace duckdb {
class Expression;

class ExpressionUtil {
public:
	//! ListEquals: check if a list of two expressions is equal (order is important)
	static bool ListEquals(const std::vector<std::unique_ptr<Expression>> &a, const std::vector<std::unique_ptr<Expression>> &b);
	static bool SetEquals(const std::vector<std::unique_ptr<Expression>> &a, const std::vector<std::unique_ptr<Expression>> &b);
};

} // namespace duckdb
