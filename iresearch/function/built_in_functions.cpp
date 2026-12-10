#include "iresearch/function/built_in_functions.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "iresearch/parser/parsed_data/create_aggregate_function_info.hpp"
#include "iresearch/parser/parsed_data/create_collation_info.hpp"
#include "iresearch/parser/parsed_data/create_copy_function_info.hpp"
#include "iresearch/parser/parsed_data/create_pragma_function_info.hpp"
#include "iresearch/parser/parsed_data/create_scalar_function_info.hpp"
#include "iresearch/parser/parsed_data/create_table_function_info.hpp"
#include "iresearch/parser/parsed_data/create_window_function_info.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"

namespace duckdb {

BuiltinFunctions::BuiltinFunctions(CatalogTransaction transaction, Catalog &catalog)
    : transaction(transaction), catalog(catalog) {
}

BuiltinFunctions::~BuiltinFunctions() {
}

Identifier BuiltinFunctions::SystemObjectName(std::string_view name) const {
	return Identifier(DBConfig::GetConfig(catalog.GetDatabase()).SystemObjectName(name));
}

static void AsBuiltin(Catalog &catalog, CreateInfo &info) {
	info.internal = true;
	auto &name = info.GetQualifiedName();
	info.SetQualifiedName(QualifiedName(name.Catalog(), *catalog.GetDefaultSchema(), name.Name()));
}

void BuiltinFunctions::AddCollation(string name, ScalarFunction function, bool combinable,
                                    bool not_required_for_equality) {
	CreateCollationInfo info(Identifier(std::move(name)), std::move(function), combinable, not_required_for_equality);
	AsBuiltin(catalog, info);
	catalog.CreateCollation(transaction, info);
}

void BuiltinFunctions::AddFunction(AggregateFunctionSet set) {
	CreateAggregateFunctionInfo info(std::move(set));
	AsBuiltin(catalog, info);
	catalog.CreateFunction(transaction, info);
}

void BuiltinFunctions::AddFunction(AggregateFunction function) {
	CreateAggregateFunctionInfo info(std::move(function));
	AsBuiltin(catalog, info);
	catalog.CreateFunction(transaction, info);
}

void BuiltinFunctions::AddFunction(PragmaFunction function) {
	CreatePragmaFunctionInfo info(std::move(function));
	AsBuiltin(catalog, info);
	catalog.CreatePragmaFunction(transaction, info);
}

void BuiltinFunctions::AddFunction(const string &name, PragmaFunctionSet functions) {
	CreatePragmaFunctionInfo info(Identifier(name), std::move(functions));
	AsBuiltin(catalog, info);
	catalog.CreatePragmaFunction(transaction, info);
}

void BuiltinFunctions::AddFunction(ScalarFunction function) {
	AddFunction(CreateScalarFunctionInfo(std::move(function)));
}

void BuiltinFunctions::AddFunction(CreateScalarFunctionInfo info) {
	AsBuiltin(catalog, info);
	catalog.CreateFunction(transaction, info);
}

void BuiltinFunctions::AddFunction(const vector<string> &names, ScalarFunction function) { // NOLINT: false positive
	for (auto &name : names) {
		function.name = Identifier(name);
		AddFunction(function);
	}
}

void BuiltinFunctions::AddFunction(ScalarFunctionSet set) {
	CreateScalarFunctionInfo info(std::move(set));
	AsBuiltin(catalog, info);
	catalog.CreateFunction(transaction, info);
}

void BuiltinFunctions::AddFunction(TableFunction function) {
	CreateTableFunctionInfo info(std::move(function));
	AsBuiltin(catalog, info);
	catalog.CreateTableFunction(transaction, info);
}

void BuiltinFunctions::AddFunction(TableFunctionSet set) {
	CreateTableFunctionInfo info(std::move(set));
	AsBuiltin(catalog, info);
	catalog.CreateTableFunction(transaction, info);
}

void BuiltinFunctions::AddFunction(CopyFunction function) {
	CreateCopyFunctionInfo info(std::move(function));
	AsBuiltin(catalog, info);
	catalog.CreateCopyFunction(transaction, info);
}

} // namespace duckdb
