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

#include "iresearch/execution/operator/helper/physical_set_variable.hpp"

#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

PhysicalSetVariable::PhysicalSetVariable(PhysicalPlan& physical_plan,
                                         const Identifier& name_p,
                                         idx_t estimated_cardinality)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::SET_VARIABLE,
                     {LogicalType::BOOLEAN}, estimated_cardinality),
    name(physical_plan.ArenaRef().MakeString(name_p.GetIdentifierName())) {}

SourceResultType PhysicalSetVariable::GetDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  OperatorSourceInput& input) const {
  return SourceResultType::FINISHED;
}

class SetVariableGlobalState : public GlobalSinkState {
 public:
  SetVariableGlobalState() {}

  bool is_set = false;
};

std::unique_ptr<GlobalSinkState> PhysicalSetVariable::GetGlobalSinkState(
  ClientContext& context) const {
  return std::make_unique<SetVariableGlobalState>();
}

SinkResultType PhysicalSetVariable::Sink(ExecutionContext& context,
                                         DataChunk& chunk,
                                         OperatorSinkInput& input) const {
  auto& gstate = downCast<SetVariableGlobalState>(input.global_state);
  if (chunk.size() != 1 || gstate.is_set) {
    throw InvalidInputException(
      "PhysicalSetVariable can only handle a single value");
  }
  context.client.config.user_variables.insert_or_assign(name.AsView(),
                                                        chunk.GetValue(0, 0));
  gstate.is_set = true;
  return SinkResultType::NEED_MORE_INPUT;
}

}  // namespace duckdb
