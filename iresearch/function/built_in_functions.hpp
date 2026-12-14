//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/built_in_functions.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/function/function.hpp"
#include "iresearch/catalog/catalog_transaction.hpp"

namespace duckdb {
struct CreateScalarFunctionInfo;

class BuiltinFunctions {
public:
	BuiltinFunctions(CatalogTransaction transaction, Catalog &catalog);
	~BuiltinFunctions();

	//! Initialize a catalog with all built-in functions
	void Initialize();

	Identifier SystemObjectName(std::string_view name) const;

public:
	void AddFunction(PragmaFunction function);
	void AddFunction(const std::string &name, PragmaFunctionSet functions);
	void AddFunction(CreateScalarFunctionInfo info);
	void AddFunction(TableFunctionSet set);
	void AddFunction(TableFunction function);
	void AddFunction(CopyFunction function);

	void AddCollation(std::string name, ScalarFunction function, bool combinable = false,
	                  bool not_required_for_equality = false);

private:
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
