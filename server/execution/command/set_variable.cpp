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

#include "server/execution/command/set_variable.hpp"

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/plan/generator.hpp"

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
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("PhysicalSetVariable can only handle a single value"));
  }
  context.client.config.user_variables.insert_or_assign(name.AsView(),
                                                        chunk.GetValue(0, 0));
  gstate.is_set = true;
  return SinkResultType::NEED_MORE_INPUT;
}

}  // namespace duckdb
