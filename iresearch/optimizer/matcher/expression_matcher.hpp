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

#include <optional>

#include "iresearch/common/exception.hpp"
#include "iresearch/optimizer/matcher/expression_type_matcher.hpp"
#include "iresearch/optimizer/matcher/function_matcher.hpp"
#include "iresearch/optimizer/matcher/set_matcher.hpp"
#include "iresearch/optimizer/matcher/type_matcher.hpp"
#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

//! The ExpressionMatcher class contains a set of matchers that can be used to
//! pattern match Expressions
class ExpressionMatcher {
 public:
  explicit ExpressionMatcher(ExpressionClass type = ExpressionClass::INVALID)
    : expr_class(type) {}
  virtual ~ExpressionMatcher() = default;

  //! Checks if the given expression matches this ExpressionMatcher. If it does,
  //! the expression is appended to the bindings list and true is returned.
  //! Otherwise, false is returned.
  virtual bool Match(
    Expression& expr,
    std::vector<std::reference_wrapper<Expression>>& bindings) const;
  virtual bool CanMatch(ExpressionClass expression_class,
                        ExpressionType expression_type) const;
  //! The functions this matcher can match, nullptr for any
  virtual const FunctionMatcher* Functions() const { return nullptr; }

  //! The ExpressionClass of the to-be-matched expression.
  //! ExpressionClass::INVALID for ANY.
  ExpressionClass expr_class;
  //! Matcher for the ExpressionType of the operator (nullptr for ANY)
  std::unique_ptr<ExpressionTypeMatcher> expr_type;
  //! Matcher for the return_type of the expression (nullptr for ANY)
  std::unique_ptr<TypeMatcher> type;
};

enum class NullConstant : uint8_t {
  Skip,
  Match,
};

class ConstantExpressionMatcher : public ExpressionMatcher {
 public:
  explicit ConstantExpressionMatcher(NullConstant null)
    : ExpressionMatcher(ExpressionClass::BOUND_CONSTANT), _null(null) {}

  bool Match(
    Expression& expr,
    std::vector<std::reference_wrapper<Expression>>& bindings) const override;

 private:
  NullConstant _null;
};

class CaseExpressionMatcher : public ExpressionMatcher {
 public:
  CaseExpressionMatcher() : ExpressionMatcher(ExpressionClass::BOUND_CASE) {}

  bool Match(
    Expression& expr,
    std::vector<std::reference_wrapper<Expression>>& bindings) const override;
};

class ComparisonExpressionMatcher : public ExpressionMatcher {
 public:
  ComparisonExpressionMatcher()
    : ExpressionMatcher(ExpressionClass::BOUND_FUNCTION),
      policy(SetMatcher::Policy::INVALID) {}
  //! The matchers for the child expressions
  std::vector<std::unique_ptr<ExpressionMatcher>> matchers;
  //! The set matcher matching policy to use
  SetMatcher::Policy policy;

  bool Match(
    Expression& expr,
    std::vector<std::reference_wrapper<Expression>>& bindings) const override;
  bool CanMatch(ExpressionClass expression_class,
                ExpressionType expression_type) const override;
};

class CastExpressionMatcher : public ExpressionMatcher {
 public:
  CastExpressionMatcher()
    : ExpressionMatcher(ExpressionClass::BOUND_FUNCTION) {}
  //! The matcher for the child expressions
  std::unique_ptr<ExpressionMatcher> matcher;

  bool Match(
    Expression& expr,
    std::vector<std::reference_wrapper<Expression>>& bindings) const override;
};

class InClauseExpressionMatcher : public ExpressionMatcher {
 public:
  InClauseExpressionMatcher()
    : ExpressionMatcher(ExpressionClass::BOUND_OPERATOR) {}
  //! The matchers for the child expressions
  std::vector<std::unique_ptr<ExpressionMatcher>> matchers;
  //! The set matcher matching policy to use
  SetMatcher::Policy policy;

  bool Match(
    Expression& expr,
    std::vector<std::reference_wrapper<Expression>>& bindings) const override;
  bool CanMatch(ExpressionClass expression_class,
                ExpressionType expression_type) const override;
};

class InUniformExpressionMatcher : public ExpressionMatcher {
 public:
  InUniformExpressionMatcher();

  //! The matchers for the probe and child expressions
  std::unique_ptr<ExpressionMatcher> probe_matcher;
  std::unique_ptr<ExpressionMatcher> child_matcher;

  bool Match(
    Expression& expr,
    std::vector<std::reference_wrapper<Expression>>& bindings) const override;
};

class ConjunctionExpressionMatcher : public ExpressionMatcher {
 public:
  ConjunctionExpressionMatcher()
    : ExpressionMatcher(ExpressionClass::BOUND_CONJUNCTION),
      policy(SetMatcher::Policy::INVALID) {}
  //! The matchers for the child expressions
  std::vector<std::unique_ptr<ExpressionMatcher>> matchers;
  //! The set matcher matching policy to use
  SetMatcher::Policy policy;

  bool Match(
    Expression& expr,
    std::vector<std::reference_wrapper<Expression>>& bindings) const override;
};

class FunctionExpressionMatcher : public ExpressionMatcher {
 public:
  explicit FunctionExpressionMatcher(std::optional<FunctionMatcher> function)
    : ExpressionMatcher(ExpressionClass::BOUND_FUNCTION),
      function(std::move(function)) {}
  //! The matchers for the child expressions
  std::vector<std::unique_ptr<ExpressionMatcher>> matchers;
  //! The set matcher matching policy to use
  SetMatcher::Policy policy;
  //! The functions to match (std::nullopt for ANY)
  std::optional<FunctionMatcher> function;

  bool Match(
    Expression& expr,
    std::vector<std::reference_wrapper<Expression>>& bindings) const override;
  const FunctionMatcher* Functions() const override {
    return function ? &*function : nullptr;
  }
};

class AggregateExpressionMatcher : public ExpressionMatcher {
 public:
  explicit AggregateExpressionMatcher(FunctionMatcher function)
    : ExpressionMatcher(ExpressionClass::BOUND_AGGREGATE),
      function(std::move(function)) {}
  //! The matchers for the child expressions
  std::vector<std::unique_ptr<ExpressionMatcher>> matchers;
  //! The set matcher matching policy to use
  SetMatcher::Policy policy;
  //! The aggregates to match
  FunctionMatcher function;

  bool Match(
    Expression& expr,
    std::vector<std::reference_wrapper<Expression>>& bindings) const override;
};

//! The FoldableConstant matcher matches any expression that is foldable into a
//! constant by the ExpressionExecutor (i.e. scalar but not
//! aggregate/window/parameter)
class FoldableConstantMatcher : public ExpressionMatcher {
 public:
  FoldableConstantMatcher() : ExpressionMatcher(ExpressionClass::INVALID) {}

  bool Match(
    Expression& expr,
    std::vector<std::reference_wrapper<Expression>>& bindings) const override;
  bool CanMatch(ExpressionClass expression_class,
                ExpressionType expression_type) const override;
};

//! The stable expression matcher matches only stable expressions (non-volatile)
class StableExpressionMatcher : public ExpressionMatcher {
 public:
  StableExpressionMatcher() : ExpressionMatcher(ExpressionClass::INVALID) {}

  bool Match(
    Expression& expr,
    std::vector<std::reference_wrapper<Expression>>& bindings) const override;
};

}  // namespace duckdb
