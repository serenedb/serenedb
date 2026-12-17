#include "iresearch/function/scalar/generic_functions.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/transaction/meta_transaction.hpp"

namespace duckdb {

namespace {
struct GetVariableBindData : FunctionData {
	explicit GetVariableBindData(Value value_p) : value(std::move(value_p)) {
	}

	Value value;

	bool Equals(const FunctionData &other_p) const override {
		const auto &other = other_p.Cast<GetVariableBindData>();
		return Value::NotDistinctFrom(value, other.value);
	}

	std::unique_ptr<FunctionData> Copy() const override {
		return std::make_unique<GetVariableBindData>(value);
	}
};

std::unique_ptr<FunctionData> GetVariableBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &arguments = input.GetArguments();
	auto &function = input.GetBoundFunction();

	if (arguments[0]->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDETERMINATE_DATATYPE), ERR_MSG("Parameter types could not be resolved"));
	}
	auto variable_name = input.GetConstant(0);
	Value value;
	if (!variable_name.IsNull()) {
		ClientConfig::GetConfig(context).GetUserVariable(variable_name.ToString(), value);
	}
	function.SetReturnType(value.type());
	return std::make_unique<GetVariableBindData>(std::move(value));
}

std::unique_ptr<Expression> BindGetVariableExpression(FunctionBindExpressionInput &input) {
	if (!input.bind_data) {
		// unknown type
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("input.bind_data should be set"));
	}
	auto &bind_data = input.bind_data->Cast<GetVariableBindData>();
	// emit a constant expression
	return std::make_unique<BoundConstantExpression>(bind_data.value);
}

} // namespace

ScalarFunction GetVariableFun::GetFunction() {
	ScalarFunction getvar("getvariable", {}, LogicalType::ANY, nullptr, GetVariableBind, nullptr);
	getvar.GetSignature().AddParameter("variable_name", LogicalType::VARCHAR);
	getvar.SetBindExpressionCallback(BindGetVariableExpression);
	// the value of the variable can change between queries
	getvar.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
	return getvar;
}

} // namespace duckdb
