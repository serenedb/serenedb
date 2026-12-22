//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/expression_util.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/tree_delete.hpp"
#include "iresearch/parser/base_expression.hpp"
#include <vector>

namespace duckdb {

class ExpressionUtil {
public:
	//! ListEquals: check if a list of two expressions is equal (order is important)
	static bool ListEquals(const std::vector<std::unique_ptr<ParsedExpression>> &a,
	                       const std::vector<std::unique_ptr<ParsedExpression>> &b);
	static bool ListEquals(const std::vector<std::unique_ptr<Expression>> &a, const std::vector<std::unique_ptr<Expression>> &b);
	static bool SetEquals(const std::vector<std::unique_ptr<Expression>> &a, const std::vector<std::unique_ptr<Expression>> &b);

private:
	template <class T>
	static bool ExpressionListEquals(const std::vector<std::unique_ptr<T>> &a, const std::vector<std::unique_ptr<T>> &b);
	template <class T>
	static bool ExpressionSetEquals(const std::vector<std::unique_ptr<T>> &a, const std::vector<std::unique_ptr<T>> &b);
};

} // namespace duckdb
