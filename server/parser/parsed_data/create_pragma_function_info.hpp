//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/create_pragma_function_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/parsed_data/create_function_info.hpp"
#include "iresearch/function/function_set.hpp"

#include "iresearch/common/identifier.hpp"
namespace duckdb {

struct CreatePragmaFunctionInfo : public CreateFunctionInfo {
	DUCKDB_API explicit CreatePragmaFunctionInfo(PragmaFunction function);
	DUCKDB_API explicit CreatePragmaFunctionInfo(PragmaFunctionSet functions);
	DUCKDB_API CreatePragmaFunctionInfo(Identifier name, PragmaFunctionSet functions);

	PragmaFunctionSet functions;

public:
	DUCKDB_API std::unique_ptr<CreateInfo> Copy() const override;
};

} // namespace duckdb
