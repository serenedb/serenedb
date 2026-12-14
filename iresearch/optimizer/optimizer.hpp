//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/optimizer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/optimizer/optimizer_extension.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/logical_operator_visitor.hpp"
#include "iresearch/common/enums/optimizer_type.hpp"

#include <functional>

namespace duckdb {
class Binder;
class FilterStatisticsOptimizer;
class SQLStatement;

class Optimizer {
public:
	Optimizer(Binder &binder, ClientContext &context);

	//! Optimize a plan by running specialized optimizers
	std::unique_ptr<LogicalOperator> Optimize(std::unique_ptr<LogicalOperator> plan);
	//! Lower aggregates whose ordinary grouped execution requires an explicit relational plan.
	std::unique_ptr<LogicalOperator> LowerMandatoryAggregateRewrites(std::unique_ptr<LogicalOperator> plan);
	//! Return a reference to the client context of this optimizer
	ClientContext &GetContext();
	//! Whether the specific optimizer is disabled
	bool OptimizerDisabled(OptimizerType type);
	static bool OptimizerDisabledInternal(ClientContext &context, OptimizerType type);
	static bool OptimizerDisabled(ClientContext &context, OptimizerType type);

	//! Pre-binder statement-level optimization pass
	static void OptimizeStatement(Binder &binder, ClientContext &context, std::unique_ptr<SQLStatement> &statement);
	static void AddExpressionRules(ExpressionRewriter &rewriter);
	static std::unique_ptr<Expression> OptimizeExpression(ClientContext &context, std::unique_ptr<Expression> expr);
	static void OptimizeExpressions(ClientContext &context, std::vector<std::unique_ptr<Expression>> &expressions);
	static void TrackDataVersions(LogicalOperator &plan);

public:
	ClientContext &context;
	Binder &binder;
	ExpressionRewriter rewriter;

private:
	friend class FilterStatisticsOptimizer;

	void RunBuiltInOptimizers();
	void RunOptimizer(OptimizerType type, const std::function<void()> &callback);
	void Verify(LogicalOperator &op);

public:
	// helper functions
	std::unique_ptr<Expression> BindScalarFunction(const Identifier &name, std::unique_ptr<Expression> c1);
	std::unique_ptr<Expression> BindScalarFunction(const Identifier &name, std::unique_ptr<Expression> c1,
	                                          std::unique_ptr<Expression> c2);
	std::unique_ptr<Expression> BindScalarFunction(const Identifier &name, std::unique_ptr<Expression> c1,
	                                          std::unique_ptr<Expression> c2, std::unique_ptr<Expression> c3);

private:
	std::unique_ptr<LogicalOperator> plan;
	//! Value of the enable_optimizer setting, read once per optimizer
	bool enable_optimizer;
	//! Snapshot of the registered optimizer extensions, taken once per optimizer
	ExtensionCallbackIteratorHelper<OptimizerExtension> optimizer_extensions;

private:
	std::unique_ptr<Expression> BindScalarFunction(const Identifier &name, std::vector<std::unique_ptr<Expression>> children);
};

} // namespace duckdb
