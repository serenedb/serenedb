#include "iresearch/parser/parsed_data/create_window_function_info.hpp"

namespace duckdb {

CreateWindowFunctionInfo::CreateWindowFunctionInfo(WindowFunctionSet set)
    : CreateFunctionInfo(CatalogType::WINDOW_FUNCTION_ENTRY), functions(std::move(set)) {
	SetFunctionName(functions.name);
	for (auto &func : functions.functions) {
		func->GetSignature().Verify();
	}
	functions.ApplyToFunctions([&](WindowFunction &func) { func.name = functions.name; });
	internal = true;
}

std::unique_ptr<CreateInfo> CreateWindowFunctionInfo::Copy() const {
	auto result = std::make_unique<CreateWindowFunctionInfo>(functions);
	CopyFunctionProperties(*result);
	return std::move(result);
}

} // namespace duckdb
