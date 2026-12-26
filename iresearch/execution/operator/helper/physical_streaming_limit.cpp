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

#include "iresearch/execution/operator/helper/physical_streaming_limit.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>

#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/execution/operator/helper/physical_limit.hpp"
#include "iresearch/parallel/pipeline.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

PhysicalStreamingLimit::PhysicalStreamingLimit(PhysicalPlan& physical_plan,
                                               std::vector<LogicalType> types,
                                               BoundLimitNode limit_val_p,
                                               BoundLimitNode offset_val_p,
                                               idx_t estimated_cardinality,
                                               bool parallel)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::STREAMING_LIMIT,
                     std::move(types), estimated_cardinality),
    limit_val(std::move(limit_val_p)),
    offset_val(std::move(offset_val_p)),
    parallel(parallel) {}

//===--------------------------------------------------------------------===//
// Operator
//===--------------------------------------------------------------------===//
class StreamingLimitOperatorState : public OperatorState {
 public:
  explicit StreamingLimitOperatorState(const PhysicalStreamingLimit& op)
    : op(op) {
    PhysicalLimit::SetInitialLimits(op.limit_val, op.offset_val, limit, offset);
  }

  bool SupportsReuse() const override { return true; }

  void Reset() override {
    limit = optional_idx();
    offset = optional_idx();
    PhysicalLimit::SetInitialLimits(op.limit_val, op.offset_val, limit, offset);
  }

  const PhysicalStreamingLimit& op;
  optional_idx limit;
  optional_idx offset;
};

class StreamingLimitGlobalState : public GlobalOperatorState {
 public:
  explicit StreamingLimitGlobalState(ClientContext& context,
                                     const PhysicalStreamingLimit& op)
    : current_offset(0) {
    PhysicalLimit::SetInitialLimits(op.limit_val, op.offset_val, limit, offset);
    if (!offset.IsValid() && op.offset_val.GetValueExpression().IsScalar()) {
      auto val = ExpressionExecutor::EvaluateScalar(
        context, op.offset_val.GetValueExpression(), true);
      offset = PhysicalLimit::GetLimitValue(val, 0);
    }
    if (!limit.IsValid() && op.limit_val.GetValueExpression().IsScalar()) {
      auto val = ExpressionExecutor::EvaluateScalar(
        context, op.limit_val.GetValueExpression(), true);
      limit = PhysicalLimit::GetLimitValue(val, PhysicalLimit::MAX_LIMIT_VALUE);
    }
  }

  std::atomic<idx_t> current_offset;
  optional_idx limit;
  optional_idx offset;
};

std::unique_ptr<OperatorState> PhysicalStreamingLimit::GetOperatorState(
  ExecutionContext& context) const {
  return std::make_unique<StreamingLimitOperatorState>(*this);
}

std::unique_ptr<GlobalOperatorState>
PhysicalStreamingLimit::GetGlobalOperatorState(ClientContext& context) const {
  return std::make_unique<StreamingLimitGlobalState>(context, *this);
}

OperatorResultType PhysicalStreamingLimit::Execute(
  ExecutionContext& context, DataChunk& input, DataChunk& chunk,
  GlobalOperatorState& gstate_p, OperatorState& state_p) const {
  auto& gstate = downCast<StreamingLimitGlobalState>(gstate_p);
  auto& state = downCast<StreamingLimitOperatorState>(state_p);
  auto& limit = state.limit;
  auto& offset = state.offset;
  if (!limit.IsValid() || !offset.IsValid()) {
    limit = gstate.limit;
    offset = gstate.offset;
  }
  idx_t current_offset = gstate.current_offset.fetch_add(input.size());
  idx_t max_element;
  if (!PhysicalLimit::ComputeOffset(context, input, limit, offset,
                                    current_offset, max_element, limit_val,
                                    offset_val)) {
    return OperatorResultType::FINISHED;
  }
  if (PhysicalLimit::HandleOffset(input, current_offset, offset.GetIndex(),
                                  limit.GetIndex())) {
    chunk.Reference(input);
  }
  if (current_offset >= limit.GetIndex() + offset.GetIndex()) {
    context.pipeline->StopClaiming();
    return chunk.size() == 0 ? OperatorResultType::FINISHED
                             : OperatorResultType::HAVE_MORE_OUTPUT;
  }
  return OperatorResultType::NEED_MORE_INPUT;
}

OrderPreservationType PhysicalStreamingLimit::OperatorOrder() const {
  return OrderPreservationType::FIXED_ORDER;
}

bool PhysicalStreamingLimit::ParallelOperator() const { return parallel; }

InsertionOrderPreservingMap<std::string>
PhysicalStreamingLimit::ParamsToString() const {
  InsertionOrderPreservingMap<std::string> result;
  if (limit_val.Type() == LimitNodeType::CONSTANT_VALUE) {
    result["Limit"] = absl::StrCat(limit_val.GetConstantValue());
  } else if (limit_val.Type() == LimitNodeType::CONSTANT_PERCENTAGE) {
    result["Limit"] =
      absl::StrFormat("%f%%", limit_val.GetConstantPercentage());
  }
  if (offset_val.Type() == LimitNodeType::CONSTANT_VALUE) {
    auto offset = offset_val.GetConstantValue();
    if (offset > 0) {
      result["Offset"] = absl::StrCat(offset);
    }
  }
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

}  // namespace duckdb
