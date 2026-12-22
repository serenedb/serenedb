//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/logical_plan_verifier.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/execution/column_binding_resolver.hpp"
#include "iresearch/planner/logical_plan_verification_result.hpp"

namespace duckdb {

struct LogicalPlanVerificationState;

class LogicalPlanVerifier : private ColumnBindingResolver {
public:
	static void Verify(ClientContext &context, LogicalOperator &op);
	DUCKDB_API static LogicalPlanVerificationResult<LogicalPlanVerificationSuccess> VerifyAlways(LogicalOperator &op);

private:
	explicit LogicalPlanVerifier(LogicalPlanVerificationState &verification_state);

	std::unique_ptr<Expression> VisitReplace(BoundColumnRefExpression &expr, std::unique_ptr<Expression> *expr_ptr) override;
	static bool ResolveOperatorTypes(LogicalOperator &op, LogicalPlanVerificationState &verification_state);
	static void VerifyColumnBindings(LogicalOperator &op, LogicalPlanVerificationState &verification_state);
	static LogicalPlanVerificationResult<LogicalPlanVerificationSuccess>
	VerifyAlwaysInternal(LogicalOperator &op, optional_ptr<std::string> first_error);

private:
	LogicalPlanVerificationState &verification_state;
};

} // namespace duckdb
