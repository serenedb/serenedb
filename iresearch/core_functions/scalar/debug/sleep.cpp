#include "iresearch/core_functions/scalar/debug_functions.hpp"

#include "iresearch/common/time_point.hpp"
#include "iresearch/common/vector_operations/generic_executor.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"

#include <chrono>
#include <thread>

namespace duckdb {

struct NullResultType {
	using STRUCT_STATE = PrimitiveTypeState;

	static void AssignResult(Vector &result, idx_t i, NullResultType) {
		FlatVector::SetNull(result, i, true);
	}
};

static void SleepMs(ClientContext &context, int64_t sleep_ms) {
	static constexpr int64_t INTERRUPT_CHECK_INTERVAL_MS = 100;

	const auto start = TimePoint::Tick();
	while (true) {
		context.InterruptCheck();
		const auto remaining_ms = sleep_ms - static_cast<int64_t>(start.ElapsedMillis());
		if (remaining_ms <= 0) {
			break;
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(MinValue(remaining_ms, INTERRUPT_CHECK_INTERVAL_MS)));
	}
}

static void SleepFunction(DataChunk &input, ExpressionState &state, Vector &result) {
	input.Flatten();
	auto &context = state.GetContext();
	GenericExecutor::ExecuteUnary<PrimitiveType<int64_t>, NullResultType>(input.data[0], result,
	                                                                      [&context](PrimitiveType<int64_t> input) {
		                                                                      SleepMs(context, input.val);
		                                                                      return NullResultType();
	                                                                      });
}

ScalarFunction SleepMsFun::GetFunction() {
	auto sleep_fun = ScalarFunction({}, LogicalType::SQLNULL, SleepFunction, nullptr);
	sleep_fun.GetSignature().AddParameter("milliseconds", LogicalType::BIGINT);
	sleep_fun.SetVolatile();
	sleep_fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	return sleep_fun;
}

} // namespace duckdb
