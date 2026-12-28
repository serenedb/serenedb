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

#include "iresearch/execution/column_binding_resolver.hpp"
#include "iresearch/planner/logical_plan_verification_result.hpp"

namespace duckdb {

struct LogicalPlanVerificationState;

class LogicalPlanVerifier : private ColumnBindingResolver {
 public:
  static void Verify(LogicalOperator& op);
  static LogicalPlanVerificationResult<LogicalPlanVerificationSuccess>
  VerifyAlways(LogicalOperator& op);

 private:
  explicit LogicalPlanVerifier(
    LogicalPlanVerificationState& verification_state);

  std::unique_ptr<Expression> VisitReplace(
    BoundColumnRefExpression& expr,
    std::unique_ptr<Expression>* expr_ptr) override;
  static bool ResolveOperatorTypes(
    LogicalOperator& op, LogicalPlanVerificationState& verification_state);
  static void VerifyColumnBindings(
    LogicalOperator& op, LogicalPlanVerificationState& verification_state);
  static LogicalPlanVerificationResult<LogicalPlanVerificationSuccess>
  VerifyAlwaysInternal(LogicalOperator& op,
                       optional_ptr<std::string> first_error);

 private:
  LogicalPlanVerificationState& verification_state;
};

}  // namespace duckdb
