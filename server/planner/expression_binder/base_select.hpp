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

#include <absl/cleanup/cleanup.h>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "server/parser/expression_map.hpp"
#include "server/planner/expression_binder.hpp"
#include "server/planner/table_binding.hpp"

namespace duckdb {

class BoundColumnRefExpression;
class WindowExpression;

class BoundSelectNode;

class FunctionalDependencies {
 public:
  void AddValue(const Expression& expression);
  void AddKey(const Expression& expression);
  void Remove(const Expression& expression);
  bool IsDependent(const Expression& expression) const;

 private:
  struct Known {
    std::reference_wrapper<const Expression> expression;
    bool same_value;
  };

  struct Dependence {
    bool equal;
    bool same_value;
  };

  hash_t Visit(const Expression& expression, Dependence& dependence) const;

 private:
  irs::containers::FlatHashMap<hash_t, std::vector<Known>> dependencies;
};

//! The BaseSelectBinder is the base binder of the SELECT, HAVING and QUALIFY
//! binders. It can bind aggregates and window functions.
class BaseSelectBinder : public ExpressionBinder {
  friend class ColumnQualifier;

 public:
  BaseSelectBinder(Binder& binder, ClientContext& context,
                   BoundSelectNode& node);

  bool BoundAggregates() { return bound_aggregate; }
  void ResetBindings() {
    this->bound_aggregate = false;
    this->bound_columns.clear();
  }

  static bool IsFunctionallyDependent(
    const std::unique_ptr<Expression>& expr,
    const std::vector<std::reference_wrapper<Expression>>& deps);

  [[noreturn]] static void ThrowLambdaParameter(
    const ParsedExpression& parameter, bool in_window);

 protected:
  BindResult BindExpression(std::unique_ptr<ParsedExpression>& expr_ptr,
                            idx_t depth, bool root_expression = false) override;

  BindResult BindAggregate(FunctionExpression& expr,
                           const sdb::catalog::Object& function,
                           idx_t depth) override;
  std::unique_ptr<Expression> BindAggregateInput(const ParsedExpression& input,
                                                 idx_t depth,
                                                 ErrorData& error) override;

  BindResult BindGroupingFunction(OperatorExpression& op, idx_t depth) override;

  //! Binds a WINDOW expression and returns the result.
  virtual BindResult BindWindowExpression(WindowExpression& expr, idx_t depth);
  virtual BindResult BindColumnRef(std::unique_ptr<ParsedExpression>& expr_ptr,
                                   idx_t depth, bool root_expression);

  ProjectionIndex TryBindGroup(ParsedExpression& expr);
  bool MatchesGroup(ParsedExpression& expr) override;
  bool ReadsRows() const override;
  bool ClaimsAlias(ColumnRefExpression& colref) override;
  BindResult BindGroup(ParsedExpression& expr, idx_t depth,
                       ProjectionIndex group_index);

  [[nodiscard]] auto HideLambdas(bool in_window) {
    const auto outer = hidden_lambdas;
    hidden_lambdas = {
      .bindings = lambda_bindings,
      .count = lambda_bindings ? lambda_bindings->size() : 0,
      .in_window = in_window,
    };
    return absl::Cleanup{[this, outer] { hidden_lambdas = outer; }};
  }

 protected:
  struct HiddenLambdas {
    optional_ptr<std::vector<DummyBinding>> bindings;
    size_t count = 0;
    bool in_window = false;
  };

  bool inside_window = false;
  bool inside_aggregate = false;
  bool bound_aggregate = false;
  bool inside_aggregate_filter = false;
  HiddenLambdas hidden_lambdas;

  BoundSelectNode& node;
};

}  // namespace duckdb
