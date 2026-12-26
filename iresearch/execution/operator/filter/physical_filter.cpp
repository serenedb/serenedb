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

#include "iresearch/execution/operator/filter/physical_filter.hpp"

#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/parallel/thread_context.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

PhysicalFilter::PhysicalFilter(
  PhysicalPlan& physical_plan, std::vector<LogicalType> types,
  std::vector<std::unique_ptr<Expression>> select_list,
  idx_t estimated_cardinality)
  : CachingPhysicalOperator(physical_plan, PhysicalOperatorType::FILTER,
                            std::move(types), estimated_cardinality),
    expression(BoundConjunctionExpression::Create(
      ExpressionType::CONJUNCTION_AND, std::move(select_list))) {}

class FilterState : public CachingOperatorState {
 public:
  explicit FilterState(ExecutionContext& context, Expression& expr)
    : executor(context.client, expr), sel(STANDARD_VECTOR_SIZE) {}

  ExpressionExecutor executor;
  SelectionVector sel;

 public:
  void Finalize(const PhysicalOperator& op,
                ExecutionContext& context) override {
    context.thread.profiler.Flush(op);
  }

  bool SupportsReuse() const override { return true; }

  void Reset() override { ResetCachingState(); }
};

std::unique_ptr<OperatorState> PhysicalFilter::GetOperatorState(
  ExecutionContext& context) const {
  return std::make_unique<FilterState>(context, *expression);
}

OperatorResultType PhysicalFilter::ExecuteInternal(
  ExecutionContext& context, DataChunk& input, DataChunk& chunk,
  GlobalOperatorState& gstate, OperatorState& state_p) const {
  auto& state = downCast<FilterState>(state_p);
  idx_t result_count = state.executor.SelectExpression(input, state.sel);
  if (result_count == input.size()) {
    // nothing was filtered: skip adding any selection vectors
    chunk.Reference(input);
  } else if (result_count > 0) {
    chunk.Slice(input, state.sel, result_count);
  }
  return OperatorResultType::NEED_MORE_INPUT;
}

InsertionOrderPreservingMap<std::string> PhysicalFilter::ParamsToString()
  const {
  InsertionOrderPreservingMap<std::string> result;
  result["__expression__"] = expression->GetName().GetIdentifierName();
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

}  // namespace duckdb
