#include "iresearch/core_functions/scalar/random_functions.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/common/limits.hpp"
#include "iresearch/common/random_engine.hpp"

namespace duckdb {

namespace {

struct SetseedBindData : public FunctionData {
	//! The client context for the function call
	ClientContext &context;

	explicit SetseedBindData(ClientContext &context) : context(context) {
	}

	std::unique_ptr<FunctionData> Copy() const override {
		return std::make_unique<SetseedBindData>(context);
	}

	bool Equals(const FunctionData &other_p) const override {
		return true;
	}
};

void SetSeedFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<SetseedBindData>();
	auto &input = args.data[0];
	input.Flatten();

	auto input_seeds = FlatVector::GetData<double>(input);
	uint32_t half_max = NumericLimits<uint32_t>::Maximum() / 2;

	auto &random_engine = RandomEngine::Get(info.context);
	for (idx_t i = 0; i < args.size(); i++) {
		if (input_seeds[i] < -1.0 || input_seeds[i] > 1.0 || Value::IsNan(input_seeds[i])) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
			                ERR_MSG("SETSEED accepts seed values between -1.0 and 1.0, inclusive"));
		}
		auto norm_seed = LossyNumericCast<uint32_t>((input_seeds[i] + 1.0) * half_max);
		random_engine.SetSeed(norm_seed);
	}

	ConstantVector::SetNull(result, count_t(args.size()));
}

std::unique_ptr<FunctionData> SetSeedBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	return std::make_unique<SetseedBindData>(context);
}

} // namespace

ScalarFunction SetseedFun::GetFunction() {
	ScalarFunction setseed("setseed", {}, LogicalType::SQLNULL, SetSeedFunction, SetSeedBind);
	setseed.GetSignature().AddParameter("seed", LogicalType::DOUBLE);
	setseed.SetVolatile();
	setseed.SetFallible();
	return setseed;
}

} // namespace duckdb
