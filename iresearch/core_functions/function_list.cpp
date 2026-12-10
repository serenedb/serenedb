#include "iresearch/core_functions/function_list.hpp"
#include "iresearch/core_functions/aggregate/algebraic_functions.hpp"
#include "iresearch/core_functions/aggregate/distributive_functions.hpp"
#include "iresearch/core_functions/aggregate/holistic_functions.hpp"
#include "iresearch/core_functions/aggregate/nested_functions.hpp"
#include "iresearch/core_functions/aggregate/regression_functions.hpp"
#include "iresearch/core_functions/aggregate/variant_functions.hpp"
#include "iresearch/core_functions/scalar/bit_functions.hpp"
#include "iresearch/core_functions/scalar/blob_functions.hpp"
#include "iresearch/core_functions/scalar/date_functions.hpp"
#include "iresearch/core_functions/scalar/enum_functions.hpp"
#include "iresearch/core_functions/scalar/generic_functions.hpp"
#include "iresearch/core_functions/scalar/list_functions.hpp"
#include "iresearch/core_functions/scalar/map_functions.hpp"
#include "iresearch/core_functions/scalar/math_functions.hpp"
#include "iresearch/core_functions/scalar/operators_functions.hpp"
#include "iresearch/core_functions/scalar/random_functions.hpp"
#include "iresearch/core_functions/scalar/string_functions.hpp"
#include "iresearch/core_functions/scalar/struct_functions.hpp"
#include "iresearch/core_functions/scalar/union_functions.hpp"
#include "iresearch/core_functions/scalar/array_functions.hpp"
#include "iresearch/core_functions/scalar/debug_functions.hpp"

namespace duckdb {

// Scalar Function
#define DUCKDB_SCALAR_FUNCTION_BASE(_PARAM, _NAME, _ALIAS_OF)                                                                     \
	{ _NAME, _ALIAS_OF, _PARAM::Parameters, _PARAM::Description, _PARAM::Example, _PARAM::Categories, _PARAM::GetFunction, nullptr, nullptr, nullptr }
#define DUCKDB_SCALAR_FUNCTION(_PARAM)       DUCKDB_SCALAR_FUNCTION_BASE(_PARAM, _PARAM::Name, _PARAM::Name)
#define DUCKDB_SCALAR_FUNCTION_ALIAS(_PARAM) DUCKDB_SCALAR_FUNCTION_BASE(_PARAM::ALIAS, _PARAM::Name, _PARAM::ALIAS::Name)
// Scalar Function Set
#define DUCKDB_SCALAR_FUNCTION_SET_BASE(_PARAM, _NAME, _ALIAS_OF)                                                                 \
	{ _NAME, _ALIAS_OF, _PARAM::Parameters, _PARAM::Description, _PARAM::Example, _PARAM::Categories, nullptr, _PARAM::GetFunctions, nullptr, nullptr }
#define DUCKDB_SCALAR_FUNCTION_SET(_PARAM)       DUCKDB_SCALAR_FUNCTION_SET_BASE(_PARAM, _PARAM::Name, _PARAM::Name)
#define DUCKDB_SCALAR_FUNCTION_SET_ALIAS(_PARAM) DUCKDB_SCALAR_FUNCTION_SET_BASE(_PARAM::ALIAS, _PARAM::Name, _PARAM::ALIAS::Name)
// Aggregate Function
#define DUCKDB_AGGREGATE_FUNCTION_BASE(_PARAM, _NAME, _ALIAS_OF)                                                                  \
	{ _NAME, _ALIAS_OF, _PARAM::Parameters, _PARAM::Description, _PARAM::Example, _PARAM::Categories, nullptr, nullptr, _PARAM::GetFunction, nullptr }
#define DUCKDB_AGGREGATE_FUNCTION(_PARAM)       DUCKDB_AGGREGATE_FUNCTION_BASE(_PARAM, _PARAM::Name, _PARAM::Name)
#define DUCKDB_AGGREGATE_FUNCTION_ALIAS(_PARAM) DUCKDB_AGGREGATE_FUNCTION_BASE(_PARAM::ALIAS, _PARAM::Name, _PARAM::ALIAS::Name)
// Aggregate Function Set
#define DUCKDB_AGGREGATE_FUNCTION_SET_BASE(_PARAM, _NAME, _ALIAS_OF)                                                              \
	{ _NAME, _ALIAS_OF, _PARAM::Parameters, _PARAM::Description, _PARAM::Example, _PARAM::Categories, nullptr, nullptr, nullptr, _PARAM::GetFunctions }
#define DUCKDB_AGGREGATE_FUNCTION_SET(_PARAM)       DUCKDB_AGGREGATE_FUNCTION_SET_BASE(_PARAM, _PARAM::Name, _PARAM::Name)
#define DUCKDB_AGGREGATE_FUNCTION_SET_ALIAS(_PARAM) DUCKDB_AGGREGATE_FUNCTION_SET_BASE(_PARAM::ALIAS, _PARAM::Name, _PARAM::ALIAS::Name)
#define FINAL_FUNCTION                                                                                                 \
	{ nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr }

// scripts/codegen/generate_functions.py generates the entries from the functions.json files
static const StaticFunctionDefinition core_functions[] = {
#include "iresearch/core_functions/function_list.gen.inc"
	FINAL_FUNCTION
};

const StaticFunctionDefinition *CoreFunctionList::GetFunctionList() {
	return core_functions;
}

} // namespace duckdb
