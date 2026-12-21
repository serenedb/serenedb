#include "iresearch/duckdb.hpp"
#include "iresearch/core_functions/function_list.hpp"
#include "iresearch/main/builtins.hpp"

namespace duckdb {

void RegisterCoreFunctions(BuiltinFunctions &loader) {
	FunctionList::RegisterFunctions(loader, CoreFunctionList::GetFunctionList());
}

} // namespace duckdb
