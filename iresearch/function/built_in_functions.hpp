//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/built_in_functions.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_transaction.hpp"
#include "iresearch/common/constants.hpp"
#include "iresearch/function/cast/cast_function_set.hpp"
#include "iresearch/function/function.hpp"
#include "iresearch/function/function_set.hpp"
#include "iresearch/main/profiler/metric_info.hpp"
#include "iresearch/main/secret/secret.hpp"
#include "iresearch/parser/parsed_data/create_type_info.hpp"

namespace duckdb {
class DatabaseInstance;
class TableFunctionCatalogEntry;
struct CreateAggregateFunctionInfo;
struct CreateCollationInfo;
struct CreateMacroInfo;
struct CreateScalarFunctionInfo;
struct CreateTableFunctionInfo;
struct CreateWindowFunctionInfo;

class BuiltinFunctions {
public:
	BuiltinFunctions(CatalogTransaction transaction, Catalog &catalog);
	explicit BuiltinFunctions(DatabaseInstance &db);
	~BuiltinFunctions();

	//! Initialize a catalog with all built-in functions
	void Initialize();

	Identifier SystemObjectName(std::string_view name) const;
	DatabaseInstance &GetDatabaseInstance() const;

public:
	void AddFunction(ScalarFunction function);
	void AddFunction(ScalarFunctionSet function);
	void AddFunction(CreateScalarFunctionInfo info);
	void AddFunction(AggregateFunction function);
	void AddFunction(AggregateFunctionSet function);
	void AddFunction(CreateAggregateFunctionInfo info);
	void AddFunction(CreateWindowFunctionInfo info);
	void AddFunction(TableFunction function);
	void AddFunction(TableFunctionSet function);
	void AddFunction(CreateTableFunctionInfo info);
	void AddFunction(PragmaFunction function);
	void AddFunction(PragmaFunctionSet function);
	void AddFunction(const string &name, PragmaFunctionSet functions);
	void AddFunction(CreateSecretFunction function);
	void AddFunction(CopyFunction function);
	void AddFunction(CreateMacroInfo &info);

	void AddCollation(CreateCollationInfo &info);
	void AddCollation(string name, ScalarFunction function, bool combinable = false,
	                  bool not_required_for_equality = false);

	ScalarFunctionCatalogEntry &GetFunction(const Identifier &name);
	TableFunctionCatalogEntry &GetTableFunction(const Identifier &name);
	AggregateFunctionCatalogEntry &GetAggregateFunction(const Identifier &name);
	optional_ptr<CatalogEntry> TryGetFunction(const Identifier &name);
	optional_ptr<CatalogEntry> TryGetTableFunction(const Identifier &name);
	optional_ptr<CatalogEntry> TryGetAggregateFunction(const Identifier &name);

	void AddFunctionOverload(ScalarFunction function);
	void AddFunctionOverload(ScalarFunctionSet function);
	void AddFunctionOverload(AggregateFunction function);

	void AddType(string type_name, LogicalType type, bind_logical_type_function_t bind_function = nullptr);
	void AddSecretType(SecretType secret_type);
	void AddCastFunction(const LogicalType &source, const LogicalType &target, bind_cast_function_t function,
	                     int64_t implicit_cast_cost = -1);
	void AddCastFunction(const LogicalType &source, const LogicalType &target, BoundCastInfo function,
	                     int64_t implicit_cast_cost = -1);
	void AddCombineTypesRule(CombineTypesRule rule);
	void AddMetric(MetricInfo info);

private:
	optional_ptr<CatalogEntry> TryGetEntry(const Identifier &name, CatalogType type);

	CatalogTransaction transaction;
	Catalog &catalog;

private:
	template <class T>
	void Register() {
		T::RegisterFunction(*this);
	}

	// table-producing functions
	void RegisterSQLiteFunctions();
	void RegisterReadFunctions();
	void RegisterTableFunctions();
	void RegisterArrowFunctions();
	void RegisterSnifferFunction();
	void RegisterCopyFunctions();

	// pragmas
	void RegisterPragmaFunctions();
};

} // namespace duckdb
