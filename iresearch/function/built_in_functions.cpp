#include "iresearch/function/built_in_functions.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "iresearch/parser/parsed_data/create_aggregate_function_info.hpp"
#include "iresearch/parser/parsed_data/create_collation_info.hpp"
#include "iresearch/parser/parsed_data/create_copy_function_info.hpp"
#include "iresearch/parser/parsed_data/create_macro_info.hpp"
#include "iresearch/parser/parsed_data/create_pragma_function_info.hpp"
#include "iresearch/parser/parsed_data/create_scalar_function_info.hpp"
#include "iresearch/parser/parsed_data/create_table_function_info.hpp"
#include "iresearch/parser/parsed_data/create_window_function_info.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/profiler/metrics_manager.hpp"
#include "iresearch/main/secret/secret_manager.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"

namespace duckdb {

BuiltinFunctions::BuiltinFunctions(CatalogTransaction transaction, Catalog &catalog)
    : transaction(transaction), catalog(catalog) {
}

BuiltinFunctions::BuiltinFunctions(DatabaseInstance &db)
    : BuiltinFunctions(CatalogTransaction::GetSystemTransaction(db), Catalog::GetSystemCatalog(db)) {
}

BuiltinFunctions::~BuiltinFunctions() = default;

DatabaseInstance &BuiltinFunctions::GetDatabaseInstance() const {
	return catalog.GetDatabase();
}

static void AsBuiltin(Catalog &catalog, CreateInfo &info) {
	info.internal = true;
	auto &name = info.GetQualifiedName();
	if (name.Schema() == DEFAULT_SCHEMA) {
		info.SetQualifiedName(QualifiedName(name.Catalog(), *catalog.GetDefaultSchema(), name.Name()));
	}
}

void BuiltinFunctions::AddFunction(ScalarFunction function) {
	ScalarFunctionSet set {function.name};
	set.AddFunction(std::move(function));
	AddFunction(std::move(set));
}

void BuiltinFunctions::AddFunction(ScalarFunctionSet function) {
	CreateScalarFunctionInfo info(std::move(function));
	info.on_conflict = OnCreateConflict::ALTER_ON_CONFLICT;
	AddFunction(std::move(info));
}

void BuiltinFunctions::AddFunction(CreateScalarFunctionInfo info) {
	D_ASSERT(!info.functions.name.empty());
	AsBuiltin(catalog, info);
	catalog.CreateFunction(transaction, info);
}

void BuiltinFunctions::AddFunction(AggregateFunction function) {
	AggregateFunctionSet set {function.name};
	set.AddFunction(std::move(function));
	AddFunction(std::move(set));
}

void BuiltinFunctions::AddFunction(AggregateFunctionSet function) {
	CreateAggregateFunctionInfo info(std::move(function));
	info.on_conflict = OnCreateConflict::ALTER_ON_CONFLICT;
	AddFunction(std::move(info));
}

void BuiltinFunctions::AddFunction(CreateAggregateFunctionInfo info) {
	D_ASSERT(!info.functions.name.empty());
	AsBuiltin(catalog, info);
	catalog.CreateFunction(transaction, info);
}

void BuiltinFunctions::AddFunction(CreateWindowFunctionInfo info) {
	D_ASSERT(!info.functions.name.empty());
	AsBuiltin(catalog, info);
	catalog.CreateFunction(transaction, info);
}

void BuiltinFunctions::AddFunction(TableFunction function) {
	TableFunctionSet set {function.name};
	set.AddFunction(std::move(function));
	AddFunction(std::move(set));
}

void BuiltinFunctions::AddFunction(TableFunctionSet function) {
	D_ASSERT(!function.name.empty());
	CreateTableFunctionInfo info(std::move(function));
	info.on_conflict = OnCreateConflict::ALTER_ON_CONFLICT;
	AddFunction(std::move(info));
}

void BuiltinFunctions::AddFunction(CreateTableFunctionInfo info) {
	D_ASSERT(!info.functions.name.empty());
	AsBuiltin(catalog, info);
	catalog.CreateFunction(transaction, info);
}

void BuiltinFunctions::AddFunction(PragmaFunction function) {
	D_ASSERT(!function.name.empty());
	PragmaFunctionSet set {function.name};
	set.AddFunction(std::move(function));
	AddFunction(std::move(set));
}

void BuiltinFunctions::AddFunction(PragmaFunctionSet function) {
	D_ASSERT(!function.name.empty());
	CreatePragmaFunctionInfo info(std::move(function));
	AsBuiltin(catalog, info);
	catalog.CreatePragmaFunction(transaction, info);
}

void BuiltinFunctions::AddFunction(const std::string &name, PragmaFunctionSet functions) {
	CreatePragmaFunctionInfo info(Identifier(name), std::move(functions));
	AsBuiltin(catalog, info);
	catalog.CreatePragmaFunction(transaction, info);
}

void BuiltinFunctions::AddFunction(CreateSecretFunction function) {
	D_ASSERT(!function.secret_type.empty());
	DBConfig::GetConfig(catalog.GetDatabase())
	    .secret_manager->RegisterSecretFunction(std::move(function), OnCreateConflict::ERROR_ON_CONFLICT);
}

void BuiltinFunctions::AddFunction(CopyFunction function) {
	CreateCopyFunctionInfo info(std::move(function));
	AsBuiltin(catalog, info);
	catalog.CreateCopyFunction(transaction, info);
}

void BuiltinFunctions::AddFunction(CreateMacroInfo &info) {
	AsBuiltin(catalog, info);
	catalog.CreateFunction(transaction, info);
}

void BuiltinFunctions::AddCollation(CreateCollationInfo &info) {
	AsBuiltin(catalog, info);
	info.on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
	catalog.CreateCollation(transaction, info);

	CreateScalarFunctionInfo function(info.function);
	AsBuiltin(catalog, function);
	function.on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
	catalog.CreateFunction(transaction, function);
}

void BuiltinFunctions::AddCollation(std::string name, ScalarFunction function, bool combinable,
                                    bool not_required_for_equality) {
	CreateCollationInfo info(Identifier(std::move(name)), std::move(function), combinable, not_required_for_equality);
	AsBuiltin(catalog, info);
	catalog.CreateCollation(transaction, info);
}

optional_ptr<CatalogEntry> BuiltinFunctions::TryGetEntry(const Identifier &name, CatalogType type) {
	D_ASSERT(!name.empty());
	auto &schema = catalog.GetSchema(transaction, *catalog.GetDefaultSchema());
	return schema.GetEntry(transaction, type, name);
}

optional_ptr<CatalogEntry> BuiltinFunctions::TryGetFunction(const Identifier &name) {
	return TryGetEntry(name, CatalogType::SCALAR_FUNCTION_ENTRY);
}

ScalarFunctionCatalogEntry &BuiltinFunctions::GetFunction(const Identifier &name) {
	auto entry = TryGetFunction(name);
	if (!entry) {
		throw InvalidInputException("Function with name %s not found", name);
	}
	return entry->Cast<ScalarFunctionCatalogEntry>();
}

optional_ptr<CatalogEntry> BuiltinFunctions::TryGetTableFunction(const Identifier &name) {
	return TryGetEntry(name, CatalogType::TABLE_FUNCTION_ENTRY);
}

TableFunctionCatalogEntry &BuiltinFunctions::GetTableFunction(const Identifier &name) {
	auto entry = TryGetTableFunction(name);
	if (!entry) {
		throw InvalidInputException("Table function with name %s not found", name);
	}
	return entry->Cast<TableFunctionCatalogEntry>();
}

optional_ptr<CatalogEntry> BuiltinFunctions::TryGetAggregateFunction(const Identifier &name) {
	return TryGetEntry(name, CatalogType::AGGREGATE_FUNCTION_ENTRY);
}

AggregateFunctionCatalogEntry &BuiltinFunctions::GetAggregateFunction(const Identifier &name) {
	auto entry = TryGetAggregateFunction(name);
	if (!entry) {
		throw InvalidInputException("Aggregate function with name %s not found", name);
	}
	return entry->Cast<AggregateFunctionCatalogEntry>();
}

template <class SET>
static void MergeOverloads(SET &functions, const SET &new_overloads) {
	if (!functions.MergeFunctionSet(new_overloads)) {
		throw InternalException("A function %s with the same parameters is already registered", functions.name);
	}
}

void BuiltinFunctions::AddFunctionOverload(ScalarFunction function) {
	ScalarFunctionSet set {function.name};
	set.AddFunction(std::move(function));
	AddFunctionOverload(std::move(set));
}

void BuiltinFunctions::AddFunctionOverload(ScalarFunctionSet functions) { // NOLINT
	D_ASSERT(!functions.name.empty());
	auto &scalar_function = GetFunction(functions.name);
	for (auto &function : functions.functions) {
		function = scalar_function.FinalizeFunction(*function);
	}
	MergeOverloads(scalar_function.functions, functions);
}

void BuiltinFunctions::AddFunctionOverload(AggregateFunction function) {
	auto &aggregate_function = GetAggregateFunction(function.name);
	aggregate_function.FinalizeFunction(function);
	AggregateFunctionSet set {function.name};
	set.AddFunction(std::move(function));
	MergeOverloads(aggregate_function.functions, set);
}

void BuiltinFunctions::AddType(std::string type_name, LogicalType type, bind_logical_type_function_t bind_modifiers) {
	D_ASSERT(!type_name.empty());
	CreateTypeInfo info(std::move(type_name), std::move(type), bind_modifiers);
	info.temporary = true;
	info.internal = true;
	auto &name = info.GetQualifiedName();
	info.SetQualifiedName(QualifiedName(name.Catalog(), *catalog.GetDefaultSchema(), name.Name()));
	catalog.CreateType(transaction, info);
}

void BuiltinFunctions::AddSecretType(SecretType secret_type) {
	DBConfig::GetConfig(catalog.GetDatabase()).secret_manager->RegisterSecretType(secret_type);
}

void BuiltinFunctions::AddCastFunction(const LogicalType &source, const LogicalType &target,
                                       bind_cast_function_t bind_function, int64_t implicit_cast_cost) {
	DBConfig::GetConfig(catalog.GetDatabase())
	    .GetCastFunctions()
	    .RegisterCastFunction(source, target, bind_function, implicit_cast_cost);
}

void BuiltinFunctions::AddCastFunction(const LogicalType &source, const LogicalType &target, BoundCastInfo function,
                                       int64_t implicit_cast_cost) {
	DBConfig::GetConfig(catalog.GetDatabase())
	    .GetCastFunctions()
	    .RegisterCastFunction(source, target, std::move(function), implicit_cast_cost);
}

void BuiltinFunctions::AddCombineTypesRule(CombineTypesRule rule) {
	DBConfig::GetConfig(catalog.GetDatabase()).GetCastFunctions().RegisterCombineTypesRule(rule);
}

void BuiltinFunctions::AddMetric(MetricInfo info) {
	MetricsManager::Get(catalog.GetDatabase()).RegisterMetric(std::move(info));
}

} // namespace duckdb
