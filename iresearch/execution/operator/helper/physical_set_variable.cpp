#include "iresearch/execution/operator/helper/physical_set_variable.hpp"
#include "iresearch/main/client_config.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"

namespace duckdb {

PhysicalSetVariable::PhysicalSetVariable(PhysicalPlan &physical_plan, const Identifier &name_p,
                                         idx_t estimated_cardinality)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::SET_VARIABLE, {LogicalType::BOOLEAN},
                       estimated_cardinality),
      name(physical_plan.ArenaRef().MakeString(name_p.GetIdentifierName())) {
}

SourceResultType PhysicalSetVariable::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                      OperatorSourceInput &input) const {
	return SourceResultType::FINISHED;
}

class SetVariableGlobalState : public GlobalSinkState {
public:
	SetVariableGlobalState() {
	}

	bool is_set = false;
};

std::unique_ptr<GlobalSinkState> PhysicalSetVariable::GetGlobalSinkState(ClientContext &context) const {
	return std::make_unique<SetVariableGlobalState>();
}

SinkResultType PhysicalSetVariable::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &gstate = input.global_state.Cast<SetVariableGlobalState>();
	if (chunk.size() != 1 || gstate.is_set) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_CARDINALITY_VIOLATION),
		                ERR_MSG("PhysicalSetVariable can only handle a single value"));
	}
	auto &config = ClientConfig::GetConfig(context.client);
	config.SetUserVariable(name, chunk.GetValue(0, 0));
	gstate.is_set = true;
	return SinkResultType::NEED_MORE_INPUT;
}

} // namespace duckdb
