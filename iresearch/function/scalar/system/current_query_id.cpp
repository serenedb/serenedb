#include "iresearch/function/scalar/system_functions.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"

#include "utf8proc.hpp"
#include "iresearch/main/client_context.hpp"

namespace duckdb {

namespace {

struct CurrentQueryIdData : FunctionData {
	explicit CurrentQueryIdData(Value query_id_p) : query_id(std::move(query_id_p)) {
	}
	Value query_id;

	std::unique_ptr<FunctionData> Copy() const override {
		return std::make_unique<CurrentQueryIdData>(query_id);
	}
	bool Equals(const FunctionData &other_p) const override {
		return query_id == other_p.Cast<CurrentQueryIdData>().query_id;
	}
};

std::unique_ptr<FunctionData> CurrentQueryIdBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	Value query_id;
	if (context.transaction.HasActiveTransaction()) {
		query_id = Value::UBIGINT(context.transaction.GetActiveQuery());
	} else {
		query_id = Value();
	}
	return std::make_unique<CurrentQueryIdData>(query_id);
}

void CurrentQueryIdFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	const auto &info = func_expr.BindInfo()->Cast<CurrentQueryIdData>();
	result.Reference(info.query_id, count_t(args.size()));
}

} // namespace

ScalarFunction CurrentQueryId::GetFunction() {
	return ScalarFunction({}, LogicalType::UBIGINT, CurrentQueryIdFunction, CurrentQueryIdBind, nullptr, nullptr,
	                      LogicalType(LogicalTypeId::INVALID), FunctionStability::VOLATILE);
}

} // namespace duckdb
