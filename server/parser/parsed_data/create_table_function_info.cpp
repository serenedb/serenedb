#include "iresearch/parser/parsed_data/create_table_function_info.hpp"
#include "iresearch/parser/parsed_data/alter_table_function_info.hpp"

namespace duckdb {

CreateTableFunctionInfo::CreateTableFunctionInfo(TableFunction function)
    : CreateFunctionInfo(CatalogType::TABLE_FUNCTION_ENTRY), functions(function.name) {
	SetFunctionName(function.name);
	function.GetSignature().Verify();
	required_capability = function.required_capability;
	functions.AddFunction(std::move(function));
	internal = true;
}
CreateTableFunctionInfo::CreateTableFunctionInfo(TableFunctionSet set)
    : CreateFunctionInfo(CatalogType::TABLE_FUNCTION_ENTRY), functions(std::move(set)) {
	SetFunctionName(functions.name);
	for (auto &func : functions.functions) {
		func->GetSignature().Verify();
		required_capability |= func->required_capability;
	}
	functions.ApplyToFunctions([&](TableFunction &func) { func.name = functions.name; });
	internal = true;
}

std::unique_ptr<CreateInfo> CreateTableFunctionInfo::Copy() const {
	TableFunctionSet set {GetFunctionName()};
	set.functions = functions.functions;
	set.no_match_error = functions.no_match_error;
	auto result = std::make_unique<CreateTableFunctionInfo>(std::move(set));
	CopyFunctionProperties(*result);
	return std::move(result);
}

std::unique_ptr<AlterInfo> CreateTableFunctionInfo::GetAlterInfo() const {
	return std::make_unique<AddTableFunctionOverloadInfo>(
	    AlterEntryData(GetQualifiedName(), OnEntryNotFound::RETURN_NULL), functions);
}

} // namespace duckdb
