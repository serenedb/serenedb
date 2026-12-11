#include "iresearch/parser/parsed_data/create_macro_info.hpp"
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/parser/keyword_helper.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"

namespace duckdb {

CreateMacroInfo::CreateMacroInfo(CatalogType type) : CreateFunctionInfo(type, Identifier::InvalidSchema()) {
}

CreateMacroInfo::CreateMacroInfo(CatalogType type, unique_ptr<MacroFunction> function,
                                 vector<unique_ptr<MacroFunction>> extra_functions)
    : CreateFunctionInfo(type, Identifier::InvalidSchema()) {
	macros.push_back(std::move(function));
	for (auto &macro : extra_functions) {
		macros.push_back(std::move(macro));
	}
}

string CreateMacroInfo::ToString() const {
	auto result = GetCreatePrefix("MACRO");
	auto definitions = absl::StrJoin(macros, ", ", [](string *out, const unique_ptr<MacroFunction> &function) {
		absl::StrAppend(out, function->ToSQL());
	});
	absl::StrAppend(&result, QualifiedNameToString(), " ", definitions, ";");
	return result;
}

unique_ptr<CreateInfo> CreateMacroInfo::Copy() const {
	auto result = make_uniq<CreateMacroInfo>(type);
	for (auto &macro : macros) {
		result->macros.push_back(macro->Copy());
	}
	result->SetFunctionName(GetFunctionName());
	result->is_procedure = is_procedure;
	CopyFunctionProperties(*result);
	return std::move(result);
}

unique_ptr<AlterInfo> CreateMacroInfo::GetAlterInfo() const {
	return make_uniq_base<AlterInfo, ReplaceDefinitionInfo>(Copy());
}

vector<unique_ptr<MacroFunction>> CreateMacroInfo::GetAllButFirstFunction() const {
	vector<unique_ptr<MacroFunction>> result;
	for (idx_t i = 1; i < macros.size(); i++) {
		result.push_back(macros[i]->Copy());
	}
	return result;
}

} // namespace duckdb
