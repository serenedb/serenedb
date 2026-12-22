//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/create_window_function_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/parser/parsed_data/create_function_info.hpp"
#include "server/function/set.hpp"

namespace duckdb {

struct CreateWindowFunctionInfo : public CreateFunctionInfo {
	explicit CreateWindowFunctionInfo(WindowFunctionSet set);

	WindowFunctionSet functions;

public:
	std::unique_ptr<CreateInfo> Copy() const override;
};

} // namespace duckdb
