#include "iresearch/function/table/range.hpp"
#include "iresearch/common/algorithm.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/expression/bound_unnest_expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/execution/operator/projection/physical_unnest.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

struct UnnestBindData : public FunctionData {
	explicit UnnestBindData(std::vector<LogicalType> input_types_p) : input_types(std::move(input_types_p)) {
	}

	std::vector<LogicalType> input_types;

public:
	std::unique_ptr<FunctionData> Copy() const override {
		return std::make_unique<UnnestBindData>(input_types);
	}

	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<UnnestBindData>();
		return input_types == other.input_types;
	}
};

struct UnnestGlobalState : public GlobalTableFunctionState {
	UnnestGlobalState() {
	}

	std::vector<std::unique_ptr<Expression>> select_list;

	idx_t MaxThreads() const override {
		return GlobalTableFunctionState::MAX_THREADS;
	}
};

struct UnnestLocalState : public LocalTableFunctionState {
	UnnestLocalState() {
	}

	std::unique_ptr<OperatorState> operator_state;
};

static std::unique_ptr<FunctionData> UnnestBind(ClientContext &context, TableFunctionBindInput &input,
                                           std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	if (input.input_table_types.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
		                ERR_MSG("UNNEST requires at least one list or array as input"));
	}
	for (idx_t i = 0; i < input.input_table_types.size(); i++) {
		auto &input_type = input.input_table_types[i];
		if (input_type.id() != LogicalTypeId::LIST && input_type.id() != LogicalTypeId::ARRAY) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION), ERR_MSG("UNNEST requires list or array arguments"));
		}
		if (input_type.id() == LogicalTypeId::LIST) {
			return_types.push_back(ListType::GetChildType(input_type));
		} else {
			return_types.push_back(ArrayType::GetChildType(input_type));
		}
		names.push_back(input.input_table_types.size() > 1 ? Identifier(absl::StrCat("unnest", i + 1))
		                                                    : Identifier("unnest"));
	}
	return std::make_unique<UnnestBindData>(input.input_table_types);
}

static std::unique_ptr<LocalTableFunctionState> UnnestLocalInit(ExecutionContext &context, TableFunctionInitInput &input,
                                                           GlobalTableFunctionState *global_state) {
	auto &gstate = global_state->Cast<UnnestGlobalState>();

	auto result = std::make_unique<UnnestLocalState>();
	result->operator_state = PhysicalUnnest::GetState(context, gstate.select_list);
	return std::move(result);
}

static std::unique_ptr<GlobalTableFunctionState> UnnestInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->Cast<UnnestBindData>();
	auto result = std::make_unique<UnnestGlobalState>();

	for (idx_t i = 0; i < bind_data.input_types.size(); i++) {
		std::unique_ptr<Expression> child = std::make_unique<BoundReferenceExpression>(bind_data.input_types[i], i);
		if (child->GetReturnType().id() == LogicalTypeId::ARRAY) {
			child = BoundCastExpression::AddArrayCastToList(context, std::move(child));
		}
		auto bound_unnest = std::make_unique<BoundUnnestExpression>(ListType::GetChildType(child->GetReturnType()));
		bound_unnest->ChildMutable() = std::move(child);
		result->select_list.push_back(std::move(bound_unnest));
	}
	return std::move(result);
}

static OperatorResultType UnnestFunction(ExecutionContext &context, TableFunctionInput &data_p, DataChunk &input,
                                         DataChunk &output) {
	auto &state = data_p.global_state->Cast<UnnestGlobalState>();
	auto &lstate = data_p.local_state->Cast<UnnestLocalState>();
	return PhysicalUnnest::ExecuteInternal(context, input, output, *lstate.operator_state, state.select_list, false);
}

void UnnestTableFunction::RegisterFunction(BuiltinFunctions &set) {
	TableFunction unnest_function(
	    "unnest", FunctionSignature().AddPositionalOnly("list", LogicalType::ANY).AddArgs("lists", LogicalType::ANY),
	    nullptr, UnnestBind, UnnestInit, UnnestLocalInit);
	unnest_function.in_out_function = UnnestFunction;
	unnest_function.return_type = TableFunctionReturnType::SET_RETURNING_FUNCTION;
	set.AddFunction(unnest_function);
}

} // namespace duckdb
