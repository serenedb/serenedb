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

#include <functional>
#include <string_view>

#include "iresearch/common/enums/optimizer_type.hpp"
#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/optimizer/optimizer_pass.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/logical_operator_visitor.hpp"

namespace duckdb {

class Binder;
class FilterStatisticsOptimizer;

class Optimizer {
 public:
  Optimizer(Binder& binder, ClientContext& context);

  //! Optimize a plan by running specialized optimizers
  std::unique_ptr<LogicalOperator> Optimize(
    std::unique_ptr<LogicalOperator> plan);
  //! Lower aggregates whose ordinary grouped execution requires an explicit
  //! relational plan.
  std::unique_ptr<LogicalOperator> LowerMandatoryAggregateRewrites(
    std::unique_ptr<LogicalOperator> plan);
  //! Return a reference to the client context of this optimizer
  ClientContext& GetContext();
  //! Whether the specific optimizer is disabled
  bool OptimizerDisabled(OptimizerType type);
  static bool OptimizerDisabledInternal(ClientContext& context,
                                        OptimizerType type);
  static bool OptimizerDisabled(ClientContext& context, OptimizerType type);

  static void AddExpressionRules(ExpressionRewriter& rewriter);
  static std::unique_ptr<Expression> OptimizeExpression(
    ClientContext& context, std::unique_ptr<Expression> expr);
  static void OptimizeExpressions(
    ClientContext& context,
    std::vector<std::unique_ptr<Expression>>& expressions);

 public:
  ClientContext& context;
  Binder& binder;
  ExpressionRewriter rewriter;

 private:
  friend class FilterStatisticsOptimizer;

  void RunBuiltInOptimizers();
  void RunOptimizer(OptimizerType type, const std::function<void()>& callback);
  void Verify(LogicalOperator& op);

 public:
  template<typename... Arguments>
  std::unique_ptr<Expression> BindScalarFunction(std::string_view builtin,
                                                 Arguments... arguments) {
    std::vector<std::unique_ptr<Expression>> children;
    children.reserve(sizeof...(arguments));
    (children.push_back(std::move(arguments)), ...);
    return BindBuiltin(builtin, std::move(children));
  }

 private:
  std::unique_ptr<Expression> BindBuiltin(
    std::string_view name, std::vector<std::unique_ptr<Expression>> children);

  std::unique_ptr<LogicalOperator> plan;
  //! Value of the enable_optimizer setting, read once per optimizer
  bool enable_optimizer;
};

}  // namespace duckdb
