#include "iresearch/catalog/default/default_types.hpp"
#include "iresearch/parser/parsed_data/create_function_info.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/function/function_list.hpp"
#include "iresearch/function/register_function_list_helper.hpp"
#include "iresearch/parser/parsed_data/create_aggregate_function_info.hpp"
#include "iresearch/parser/parsed_data/create_scalar_function_info.hpp"
#include "iresearch/parser/parsed_data/create_window_function_info.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/catalog/catalog.hpp"

namespace duckdb {

template <class T>
static void FillExtraInfo(const StaticFunctionDefinition &function, T &info) {
	info.internal = true;
	info.alias_of = Identifier(function.alias_of);
	FillFunctionDescriptions(function, info);
	info.on_conflict = OnCreateConflict::ALTER_ON_CONFLICT;
}

void FunctionList::RegisterFunctions(BuiltinFunctions &builtins, const StaticFunctionDefinition *functions) {
	for (idx_t i = 0; functions[i].name; i++) {
		auto &function = functions[i];
		if (function.get_function || function.get_function_set) {
			// scalar function
			ScalarFunctionSet result;
			if (function.get_function) {
				result.AddFunction(function.get_function());
			} else {
				result = function.get_function_set();
			}
			result.name = Identifier(function.name);
			CreateScalarFunctionInfo info(result);
			FillExtraInfo(function, info);
			builtins.AddFunction(std::move(info));
		} else if (function.get_aggregate_function || function.get_aggregate_function_set) {
			// aggregate function
			AggregateFunctionSet result;
			if (function.get_aggregate_function) {
				result.AddFunction(function.get_aggregate_function());
			} else {
				result = function.get_aggregate_function_set();
			}
			result.name = Identifier(function.name);
			CreateAggregateFunctionInfo info(result);
			FillExtraInfo(function, info);
			builtins.AddFunction(std::move(info));
		} else if (function.get_window_function || function.get_window_function_set) {
			WindowFunctionSet result;
			if (function.get_window_function) {
				result.AddFunction(function.get_window_function());
			} else {
				result = function.get_window_function_set();
			}
			result.name = Identifier(function.name);
			CreateWindowFunctionInfo info(result);
			FillExtraInfo(function, info);
			builtins.AddFunction(std::move(info));
		} else {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Do not know how to register function of this type"));
		}
	}
}

} // namespace duckdb
