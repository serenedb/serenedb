#include "iresearch/duckdb.hpp"
#include "iresearch/core_functions/function_list.hpp"
#include "iresearch/main/builtin_extensions.hpp"

namespace duckdb {

void RegisterCoreFunctionsExtension(ExtensionLoader &loader) {
	FunctionList::RegisterExtensionFunctions(loader, CoreFunctionList::GetFunctionList());
}

} // namespace duckdb
