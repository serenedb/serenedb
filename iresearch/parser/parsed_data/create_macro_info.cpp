#include "iresearch/parser/parsed_data/create_macro_info.hpp"
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"

namespace duckdb {

CreateMacroInfo::CreateMacroInfo(CatalogType type) : CreateFunctionInfo(type, Identifier::InvalidSchema()) {
}

std::string CreateMacroInfo::ToString() const {
	auto result = GetCreatePrefix("MACRO");
	auto definitions = absl::StrJoin(macros, ", ", [](std::string *out, const std::unique_ptr<MacroFunction> &function) {
		absl::StrAppend(out, function->ToSQL());
	});
	absl::StrAppend(&result, QualifiedNameToString(), " ", definitions, ";");
	return result;
}

std::unique_ptr<CreateInfo> CreateMacroInfo::Copy() const {
	auto result = std::make_unique<CreateMacroInfo>(type);
	for (auto &macro : macros) {
		result->macros.push_back(macro->Copy());
	}
	result->SetFunctionName(GetFunctionName());
	result->is_procedure = is_procedure;
	CopyFunctionProperties(*result);
	return std::move(result);
}

std::unique_ptr<AlterInfo> CreateMacroInfo::GetAlterInfo() const {
	return std::make_unique<ReplaceDefinitionInfo>(Copy());
}

} // namespace duckdb
