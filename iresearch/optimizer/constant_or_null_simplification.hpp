//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/constant_or_null_simplification.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {
class ClientContext;
class NotNullExpressionAnalyzer;

class ConstantOrNullSimplification {
public:
	explicit ConstantOrNullSimplification(ClientContext &context);

	std::unique_ptr<LogicalOperator> Optimize(std::unique_ptr<LogicalOperator> op);

private:
	std::unique_ptr<LogicalOperator> OptimizeInternal(std::unique_ptr<LogicalOperator> op, bool plan_has_side_effects);
	std::unique_ptr<Expression> SimplifyExpression(LogicalOperator &input, std::unique_ptr<Expression> expr,
	                                          NotNullExpressionAnalyzer &analyzer, bool allow_folding);
	std::unique_ptr<LogicalOperator> OptimizeFilter(std::unique_ptr<LogicalOperator> op, bool plan_has_side_effects);

private:
	ClientContext &context;
};

} // namespace duckdb
