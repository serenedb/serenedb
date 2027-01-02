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

#include <absl/functional/function_ref.h>

#include <string_view>

#include "server/optimizer/expression_rewriter.hpp"
#include "server/optimizer/pass.hpp"
#include "server/optimizer/type.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/operator/visitor.hpp"

namespace duckdb {

class Binder;
class FilterStatisticsOptimizer;

class Optimizer {
 public:
  Optimizer(Binder& binder, ClientContext& context);

  //! Optimize a plan by running specialized optimizers
  std::unique_ptr<LogicalOperator> Optimize(
    std::unique_ptr<LogicalOperator> plan);
  //! Return a reference to the client context of this optimizer
  ClientContext& GetContext() { return context; }
  //! Whether the specific optimizer is disabled
  bool OptimizerDisabled(OptimizerType type);
  static bool OptimizerDisabledInternal(ClientContext& context,
                                        OptimizerType type);
  static bool OptimizerDisabled(ClientContext& context, OptimizerType type);
  bool BecomesSQL() const { return becomes_sql; }

  static void OptimizeExpressions(
    ClientContext& context,
    std::vector<std::unique_ptr<Expression>>& expressions);
  //! The same, whatever disabled_optimizers says
  static void RewriteExpressions(
    ClientContext& context,
    std::vector<std::unique_ptr<Expression>>& expressions);

 public:
  ClientContext& context;
  Binder& binder;
  ExpressionRewriter rewriter;

 private:
  friend class FilterStatisticsOptimizer;

  //! Lower aggregates whose ordinary grouped execution requires an explicit
  //! relational plan.
  std::unique_ptr<LogicalOperator> LowerMandatoryAggregateRewrites(
    std::unique_ptr<LogicalOperator> plan, bool lower_distinct);
  void RunBuiltInOptimizers();
  void RunOptimizer(OptimizerType type, absl::FunctionRef<void()> callback);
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
  bool has_grouping_sets = false;
  bool becomes_sql = false;
};

}  // namespace duckdb
