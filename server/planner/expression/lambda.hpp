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

#include "server/planner/expression/expression.hpp"

namespace duckdb {

class BoundLambdaExpression : public Expression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::BOUND_LAMBDA;

 public:
  BoundLambdaExpression(ExpressionType type_p, LogicalType return_type_p,
                        std::shared_ptr<Expression> lambda_expr_p,
                        idx_t parameter_count_p)
    : Expression(type_p, ExpressionClass::BOUND_LAMBDA,
                 std::move(return_type_p)),
      lambda_expr(std::move(lambda_expr_p)),
      parameter_count(parameter_count_p) {}

 public:
  optional_ptr<const Expression> LambdaExpr() const {
    return lambda_expr.get();
  }
  Expression& LambdaExprMutable() {
    D_ASSERT(lambda_expr.use_count() == 1);
    return *lambda_expr;
  }
  void SetLambdaExpr(std::shared_ptr<Expression> expr) {
    lambda_expr = std::move(expr);
  }
  const std::shared_ptr<Expression>& SharedLambdaExpr() const {
    return lambda_expr;
  }
  const std::vector<std::unique_ptr<Expression>>& Captures() const {
    return captures;
  }
  std::vector<std::unique_ptr<Expression>>& CapturesMutable() {
    return captures;
  }
  idx_t ParameterCount() const { return parameter_count; }
  const std::vector<Identifier>& ParameterNames() const {
    return parameter_names;
  }
  void SetParameterNames(std::vector<Identifier> names) {
    parameter_names = std::move(names);
  }

  std::string ToString() const override;
  bool Equals(const BaseExpression& other) const override;
  void HashNode(absl::Hasher& hasher) const override;
  std::unique_ptr<Expression> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<Expression> Deserialize(Deserializer& deserializer);

 private:
  //! The lambda expression that we'll use in the expression executor during
  //! execution
  std::shared_ptr<Expression> lambda_expr;
  //! Non-lambda constants, column references, and outer lambda parameters that
  //! we need to pass into the execution chunk
  std::vector<std::unique_ptr<Expression>> captures;
  //! The number of lhs parameters of the lambda function
  idx_t parameter_count;
  //! The names of the lhs parameters, purely for display - they do not take
  //! part in Equals, because two lambdas that differ only in their parameter
  //! names are the same expression. Can be empty, in which case ToString falls
  //! back to printing only the body
  std::vector<Identifier> parameter_names;
};

}  // namespace duckdb
