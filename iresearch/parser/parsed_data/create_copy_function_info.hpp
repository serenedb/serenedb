//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/create_copy_function_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/parsed_data/create_info.hpp"
#include "iresearch/function/copy_function.hpp"

#include "iresearch/common/identifier.hpp"
namespace duckdb {

struct CreateCopyFunctionInfo : public CreateInfo {
	DUCKDB_API explicit CreateCopyFunctionInfo(CopyFunction function);

	//! Function name
	const Identifier &GetCopyFunctionName() const {
		return qualified_name.Name();
	}
	void SetCopyFunctionName(Identifier name) {
		qualified_name = qualified_name.WithName(std::move(name));
	}
	//! The table function
	CopyFunction function;

public:
	std::unique_ptr<CreateInfo> Copy() const override;
};

} // namespace duckdb
