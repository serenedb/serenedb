#include "iresearch/function/scalar/system_functions.hpp"
#include "iresearch/transaction/meta_transaction.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/common/types/value.hpp"

#include "utf8proc.hpp"
#include "iresearch/main/client_context.hpp"

namespace duckdb {

namespace {

struct CurrentTransactionIdData : FunctionData {
	explicit CurrentTransactionIdData(Value transaction_id_p) : transaction_id(std::move(transaction_id_p)) {
	}
	Value transaction_id;

	std::unique_ptr<FunctionData> Copy() const override {
		return std::make_unique<CurrentTransactionIdData>(transaction_id);
	}
	bool Equals(const FunctionData &other_p) const override {
		return transaction_id == other_p.Cast<CurrentTransactionIdData>().transaction_id;
	}
};

std::unique_ptr<FunctionData> CurrentTransactionIdBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	Value transaction_id;
	if (context.transaction.HasActiveTransaction()) {
		transaction_id = Value::UBIGINT(context.transaction.ActiveTransaction().global_transaction_id);
	} else {
		transaction_id = Value();
	}
	return std::make_unique<CurrentTransactionIdData>(transaction_id);
}

void CurrentTransactionIdFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	const auto &info = func_expr.BindInfo()->Cast<CurrentTransactionIdData>();
	result.Reference(info.transaction_id, count_t(args.size()));
}

} // namespace

ScalarFunction CurrentTransactionId::GetFunction() {
	return ScalarFunction({}, LogicalType::UBIGINT, CurrentTransactionIdFunction, CurrentTransactionIdBind, nullptr,
	                      nullptr, LogicalType(LogicalTypeId::INVALID), FunctionStability::VOLATILE);
}

} // namespace duckdb
