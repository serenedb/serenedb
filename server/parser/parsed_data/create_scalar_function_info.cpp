#include "iresearch/parser/parsed_data/create_scalar_function_info.hpp"
#include "iresearch/parser/parsed_data/alter_scalar_function_info.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

CreateScalarFunctionInfo::CreateScalarFunctionInfo(ScalarFunction function)
    : CreateFunctionInfo(CatalogType::SCALAR_FUNCTION_ENTRY), functions(function.name) {
	SetFunctionName(function.name);
	function.GetSignature().Verify();
	required_capability = function.required_capability;
	functions.AddFunction(std::move(function));
	internal = true;
}
CreateScalarFunctionInfo::CreateScalarFunctionInfo(ScalarFunctionSet set)
    : CreateFunctionInfo(CatalogType::SCALAR_FUNCTION_ENTRY), functions(std::move(set)) {
	SetFunctionName(functions.name);
	for (auto &func : functions.functions) {
		func->GetSignature().Verify();
		required_capability |= func->required_capability;
	}
	functions.ApplyToFunctions([&](ScalarFunction &func) { func.name = functions.name; });
	internal = true;
}

std::unique_ptr<CreateInfo> CreateScalarFunctionInfo::Copy() const {
	ScalarFunctionSet set {GetFunctionName()};
	set.functions = functions.functions;
	set.no_match_error = functions.no_match_error;
	auto result = std::make_unique<CreateScalarFunctionInfo>(std::move(set));
	CopyFunctionProperties(*result);
	return std::move(result);
}

std::unique_ptr<AlterInfo> CreateScalarFunctionInfo::GetAlterInfo() const {
	return std::make_unique<AddScalarFunctionOverloadInfo>(
	    AlterEntryData(GetQualifiedName(), OnEntryNotFound::RETURN_NULL),
	    irs::utils::downCast<CreateScalarFunctionInfo>(Copy()));
}

} // namespace duckdb
