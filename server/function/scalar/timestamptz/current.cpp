#include "server/function/scalar/timestamptz/date_add.hpp"

#include "server/function/built_in_functions.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "server/session/transaction/meta.hpp"
#include "server/function/scalar/timestamptz/current.hpp"
#include "server/function/scalar/timestamptz/casts.hpp"

namespace duckdb {

static timestamp_t GetTransactionTimestamp(ExpressionState &state) {
	return MetaTransaction::Get(state.GetContext()).start_timestamp;
}

static void CurrentTimeFunction(DataChunk &input, ExpressionState &state, Vector &result) {
	D_ASSERT(input.ColumnCount() == 0);
	auto instant = GetTransactionTimestamp(state);
	ICUDateFunc::BindData data(state.GetContext());

	dtime_tz_t result_time(dtime_t(0), 0);
	ICUToTimeTZ::ToTimeTZ(data.calendar.get(), timestamp_tz_t(instant), result_time);
	auto val = Value::TIMETZ(result_time);
	result.Reference(val, count_t(input.size()));
}

static void CurrentDateFunction(DataChunk &input, ExpressionState &state, Vector &result) {
	D_ASSERT(input.ColumnCount() == 0);
	auto instant = GetTransactionTimestamp(state);

	auto val = Value::DATE(ICUMakeDate::ToDate(state.GetContext(), timestamp_tz_t(instant)));
	result.Reference(val, count_t(input.size()));
}

ScalarFunction GetCurrentTimeFun() {
	ScalarFunction current_time({}, LogicalType::TIME_TZ, CurrentTimeFunction);
	current_time.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
	current_time.SetFallible();
	return current_time;
}

ScalarFunction GetCurrentDateFun() {
	ScalarFunction current_date({}, LogicalType::DATE, CurrentDateFunction);
	current_date.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
	return current_date;
}

void RegisterICUCurrentFunctions(BuiltinFunctions &loader) {
	//	temporal + interval
	ScalarFunctionSet current_time("get_current_time");
	current_time.AddFunction(GetCurrentTimeFun());
	loader.AddFunction(current_time);

	ScalarFunctionSet current_date("current_date");
	current_date.AddFunction(GetCurrentDateFun());
	loader.AddFunction(current_date);

	current_date.SetName("today");
	loader.AddFunction(current_date);
}

} // namespace duckdb
