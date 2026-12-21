#include "iresearch/function/scalar/generic_functions.hpp"

#include <algorithm>
#include <iostream>

namespace duckdb {

namespace {

int ParseSqlState(std::string_view code) {
	const bool valid = code.size() == 5 && std::all_of(code.begin(), code.end(), [](char c) {
		                   return (c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z');
	                   });
	if (!valid) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT), ERR_MSG("unrecognized exception condition \"", code, "\""));
	}
	return MAKE_SQLSTATE(code[0], code[1], code[2], code[3], code[4]);
}

static void ErrorFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto sqlstates = args.data[1].Values<string_t>();
	for (auto entry : args.data[0].Values<string_t>()) {
		if (!entry.IsValid()) {
			FlatVector::SetNull(result, entry.GetIndex(), true);
			continue;
		}
		const auto sqlstate = sqlstates[entry.GetIndex()];
		const int code = sqlstate.IsValid() ? ParseSqlState(sqlstate.GetValue().AsView()) : ERRCODE_RAISE_EXCEPTION;
		THROW_SQL_ERROR(ERR_CODE(code), ERR_MSG(entry.GetValue().AsView()));
	}
}

} // namespace

ScalarFunction ErrorFun::GetFunction() {
	auto fun = ScalarFunction("error", {}, LogicalType::SQLNULL, ErrorFunction);
	fun.GetSignature().AddParameter("message", LogicalType::VARCHAR);
	fun.GetSignature().AddParameter("sqlstate", LogicalType::VARCHAR, Value("P0001"));
	// Set the function with side effects to avoid the optimization.
	fun.SetVolatile();
	fun.SetFallible();
	fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	return fun;
}

} // namespace duckdb
