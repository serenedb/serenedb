#include "iresearch/function/function_list.hpp"

#include "iresearch/function/aggregate/distributive_functions.hpp"
#include "iresearch/function/scalar/compressed_materialization_functions.hpp"
#include "iresearch/function/scalar/date_functions.hpp"
#include "iresearch/function/scalar/generic_functions.hpp"
#include "iresearch/function/scalar/geometry_functions.hpp"
#include "iresearch/function/scalar/list_functions.hpp"
#include "iresearch/function/scalar/map_functions.hpp"
#include "iresearch/function/scalar/variant_functions.hpp"
#include "iresearch/function/scalar/operator_functions.hpp"
#include "iresearch/function/scalar/sequence_functions.hpp"
#include "iresearch/function/scalar/string_functions.hpp"
#include "iresearch/function/scalar/struct_functions.hpp"
#include "iresearch/function/scalar/system_functions.hpp"
#include "iresearch/function/scalar/tablefilter_functions.hpp"
#include "iresearch/function/window/match_recognize_functions.hpp"
#include "iresearch/function/window/ranking_functions.hpp"
#include "iresearch/function/window/rows_functions.hpp"
#include "iresearch/function/window/value_functions.hpp"
#include "iresearch/function/scalar/comparison_functions.hpp"
#include "iresearch/parser/parsed_data/create_aggregate_function_info.hpp"
#include "iresearch/parser/parsed_data/create_scalar_function_info.hpp"

namespace duckdb {

// Scalar Function
#define DUCKDB_SCALAR_FUNCTION_BASE(_PARAM, _NAME, _ALIAS_OF)                                                          \
	{                                                                                                                  \
		_NAME, _ALIAS_OF, _PARAM::Parameters, _PARAM::Description, _PARAM::Example, _PARAM::Categories,                \
		    _PARAM::GetFunction, nullptr, nullptr, nullptr, nullptr, nullptr                                           \
	}
#define DUCKDB_SCALAR_FUNCTION(_PARAM) DUCKDB_SCALAR_FUNCTION_BASE(_PARAM, _PARAM::Name, _PARAM::Name)
#define DUCKDB_SCALAR_FUNCTION_ALIAS(_PARAM)                                                                           \
	DUCKDB_SCALAR_FUNCTION_BASE(_PARAM::ALIAS, _PARAM::Name, _PARAM::ALIAS::Name)
// Scalar Function Set
#define DUCKDB_SCALAR_FUNCTION_SET_BASE(_PARAM, _NAME, _ALIAS_OF)                                                      \
	{                                                                                                                  \
		_NAME, _ALIAS_OF, _PARAM::Parameters, _PARAM::Description, _PARAM::Example, _PARAM::Categories, nullptr,       \
		    _PARAM::GetFunctions, nullptr, nullptr, nullptr, nullptr                                                   \
	}
#define DUCKDB_SCALAR_FUNCTION_SET(_PARAM) DUCKDB_SCALAR_FUNCTION_SET_BASE(_PARAM, _PARAM::Name, _PARAM::Name)
#define DUCKDB_SCALAR_FUNCTION_SET_ALIAS(_PARAM)                                                                       \
	DUCKDB_SCALAR_FUNCTION_SET_BASE(_PARAM::ALIAS, _PARAM::Name, _PARAM::ALIAS::Name)
// Aggregate Function
#define DUCKDB_AGGREGATE_FUNCTION_BASE(_PARAM, _NAME, _ALIAS_OF)                                                       \
	{                                                                                                                  \
		_NAME, _ALIAS_OF, _PARAM::Parameters, _PARAM::Description, _PARAM::Example, _PARAM::Categories, nullptr,       \
		    nullptr, _PARAM::GetFunction, nullptr, nullptr, nullptr                                                    \
	}
#define DUCKDB_AGGREGATE_FUNCTION(_PARAM) DUCKDB_AGGREGATE_FUNCTION_BASE(_PARAM, _PARAM::Name, _PARAM::Name)
#define DUCKDB_AGGREGATE_FUNCTION_ALIAS(_PARAM)                                                                        \
	DUCKDB_AGGREGATE_FUNCTION_BASE(_PARAM::ALIAS, _PARAM::Name, _PARAM::ALIAS::Name)
// Aggregate Function Set
#define DUCKDB_AGGREGATE_FUNCTION_SET_BASE(_PARAM, _NAME, _ALIAS_OF)                                                   \
	{                                                                                                                  \
		_NAME, _ALIAS_OF, _PARAM::Parameters, _PARAM::Description, _PARAM::Example, _PARAM::Categories, nullptr,       \
		    nullptr, nullptr, _PARAM::GetFunctions, nullptr, nullptr                                                   \
	}
#define DUCKDB_AGGREGATE_FUNCTION_SET(_PARAM) DUCKDB_AGGREGATE_FUNCTION_SET_BASE(_PARAM, _PARAM::Name, _PARAM::Name)
#define DUCKDB_AGGREGATE_FUNCTION_SET_ALIAS(_PARAM)                                                                    \
	DUCKDB_AGGREGATE_FUNCTION_SET_BASE(_PARAM::ALIAS, _PARAM::Name, _PARAM::ALIAS::Name)
// Window Function
#define DUCKDB_WINDOW_FUNCTION_BASE(_PARAM, _NAME, _ALIAS_OF)                                                          \
	{                                                                                                                  \
		_NAME, _ALIAS_OF, _PARAM::Parameters, _PARAM::Description, _PARAM::Example, _PARAM::Categories, nullptr,       \
		    nullptr, nullptr, nullptr, _PARAM::GetFunction, nullptr                                                    \
	}
#define DUCKDB_WINDOW_FUNCTION(_PARAM) DUCKDB_WINDOW_FUNCTION_BASE(_PARAM, _PARAM::Name, _PARAM::Name)
#define DUCKDB_WINDOW_FUNCTION_ALIAS(_PARAM)                                                                           \
	DUCKDB_WINDOW_FUNCTION_BASE(_PARAM::ALIAS, _PARAM::Name, _PARAM::ALIAS::Name)
// Window Function Set
#define DUCKDB_WINDOW_FUNCTION_SET_BASE(_PARAM, _NAME, _ALIAS_OF)                                                      \
	{                                                                                                                  \
		_NAME, _ALIAS_OF, _PARAM::Parameters, _PARAM::Description, _PARAM::Example, _PARAM::Categories, nullptr,       \
		    nullptr, nullptr, nullptr, nullptr, _PARAM::GetFunctions                                                   \
	}
#define DUCKDB_WINDOW_FUNCTION_SET(_PARAM) DUCKDB_WINDOW_FUNCTION_SET_BASE(_PARAM, _PARAM::Name, _PARAM::Name)
#define DUCKDB_WINDOW_FUNCTION_SET_ALIAS(_PARAM)                                                                       \
	DUCKDB_WINDOW_FUNCTION_SET_BASE(_PARAM::ALIAS, _PARAM::Name, _PARAM::ALIAS::Name)
// Final Function
#define FINAL_FUNCTION                                                                                                 \
	{ nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr }

// scripts/codegen/generate_functions.py generates the entries from the functions.json files
static const StaticFunctionDefinition function[] = {
#include "iresearch/function/function_list.gen.inc"
	FINAL_FUNCTION
};

const StaticFunctionDefinition *FunctionList::GetInternalFunctionList() {
	return function;
}

} // namespace duckdb
