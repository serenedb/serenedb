//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/pragma/pragma_functions.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/function/pragma_function.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/common/optional_idx.hpp"

namespace duckdb {

struct PragmaQueries {
	static void RegisterFunction(BuiltinFunctions &set);
};

struct PragmaFunctions {
	static void RegisterFunction(BuiltinFunctions &set);
};

string PragmaShowTables(ClientContext &context, std::string_view catalog = {}, std::string_view schema = {},
                        optional_idx schema_oid = optional_idx());
string PragmaShowTablesExpanded(ClientContext &context);
string PragmaShowDatabases(ClientContext &context);
string PragmaShowVariables(ClientContext &context);
string PragmaShow(std::string_view table_name);

} // namespace duckdb
