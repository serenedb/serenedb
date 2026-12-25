//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/pragma_function.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/function/function.hpp"
#include "iresearch/parser/parsed_data/pragma_info.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"

namespace duckdb {
class ClientContext;

//! Return a substitute query to execute instead of this pragma statement
typedef std::string (*pragma_query_t)(ClientContext &context, const FunctionParameters &parameters);
//! Execute the main pragma function
typedef void (*pragma_function_t)(ClientContext &context, const FunctionParameters &parameters);

//! Pragma functions are invoked by calling PRAGMA x
//! Pragma functions come in three types:
//! * Call: function call, e.g. PRAGMA storage_info('tbl')
//!   -> call statements can take multiple parameters
//! * Statement: statement without parameters, e.g. PRAGMA show_tables
//!   -> this is similar to a call pragma but without parameters
//! Pragma functions can either return a new query to execute (pragma_query_t)
//! or they can
class PragmaFunction : public SimpleFunction { // NOLINT: work-around bug in clang-tidy
public:
	DUCKDB_API static PragmaFunction PragmaCall(const Identifier &name, pragma_function_t function,
	                                            std::vector<LogicalType> arguments,
	                                            LogicalType varargs = LogicalType::INVALID);
	//! Overloads taking a braced list, so that "{}" does not also match FunctionSignature
	static PragmaFunction PragmaCall(const Identifier &name, pragma_function_t function,
	                                 std::initializer_list<LogicalType> arguments,
	                                 LogicalType varargs = LogicalType::INVALID) {
		return PragmaCall(name, function, std::vector<LogicalType>(arguments), std::move(varargs));
	}
	//! The same, declaring the parameters in full - so that they carry their own names and defaults instead of the
	//! synthetic "colN" the type-only overloads give them
	DUCKDB_API static PragmaFunction PragmaCall(const Identifier &name, pragma_query_t query,
	                                            FunctionSignature signature);
	DUCKDB_API static PragmaFunction PragmaCall(const Identifier &name, pragma_function_t function,
	                                            FunctionSignature signature);
	// Statement
	DUCKDB_API static PragmaFunction PragmaStatement(const Identifier &name, pragma_query_t query);
	DUCKDB_API static PragmaFunction PragmaStatement(const Identifier &name, pragma_function_t function);

	DUCKDB_API std::string ToString() const;

public:
	PragmaType type;

	pragma_query_t query;
	pragma_function_t function;

private:
	PragmaFunction(Identifier name, PragmaType pragma_type, pragma_query_t query, pragma_function_t function,
	               std::vector<LogicalType> arguments, LogicalType varargs);
	PragmaFunction(Identifier name, PragmaType pragma_type, pragma_query_t query, pragma_function_t function,
	               FunctionSignature signature);
};

} // namespace duckdb
