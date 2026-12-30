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

#include <memory>
#include <utility>
#include <vector>

#include "server/catalog/lookup.hpp"
#include "server/function/scalar_function.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

//! Represents a function call that has been bound to a base function
class BoundFunctionExpression : public Expression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::BOUND_FUNCTION;

 public:
  BoundFunctionExpression(BoundScalarFunction bound_function,
                          std::vector<std::unique_ptr<Expression>> arguments,
                          std::unique_ptr<FunctionData> bind_info,
                          bool is_operator = false);

 public:
  const BoundScalarFunction& Function() const { return function; }
  BoundScalarFunction& FunctionMutable() { return function; }
  const std::vector<std::unique_ptr<Expression>>& GetChildren() const {
    return children;
  }
  std::vector<std::unique_ptr<Expression>>& GetChildrenMutable() {
    return children;
  }
  const std::unique_ptr<FunctionData>& BindInfo() const { return bind_info; }
  std::unique_ptr<FunctionData>& BindInfoMutable() { return bind_info; }
  bool IsOperator() const { return is_operator; }
  bool& IsOperatorMutable() { return is_operator; }
  const std::shared_ptr<const sdb::catalog::RunScope>& Scope() const {
    return scope;
  }
  void SetScope(std::shared_ptr<const sdb::catalog::RunScope> scope_p) {
    scope = std::move(scope_p);
  }

  using Expression::IsVolatile;
  bool IsConsistent() const override;
  bool IsFoldable() const override;
  bool CanThrow() const override;
  //! Whether the function itself can throw, apart from its arguments
  bool NodeCanThrow() const;
  bool RequiresOrderedExecution() const override;
  bool IsParallelUnsafe() const override;
  std::string ToString() const override;
  bool PropagatesNullValues() const override;
  bool Equals(const BaseExpression& other) const override;

  std::unique_ptr<Expression> Copy() const override;
  std::unique_ptr<Expression> CopyWithChildren(
    std::vector<std::unique_ptr<Expression>> new_children) const;
  void Verify() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<Expression> Deserialize(Deserializer& deserializer);

 protected:
  bool IsNodeVolatile() const override;
  hash_t NodeHash() const override {
    return CombineHash(Expression::NodeHash(), function.Hash());
  }

 private:
  static ExpressionType GetFunctionExpressionType(
    const BoundScalarFunction& bound_function,
    const std::vector<std::unique_ptr<Expression>>& arguments,
    optional_ptr<FunctionData> bind_info);

 private:
  //! The bound function expression
  BoundScalarFunction function;
  //! List of child-expressions of the function
  std::vector<std::unique_ptr<Expression>> children;
  //! The bound function data (if any)
  std::unique_ptr<FunctionData> bind_info;
  //! Whether or not the function is an operator, only used for rendering
  bool is_operator;
  std::shared_ptr<const sdb::catalog::RunScope> scope;
};

}  // namespace duckdb
