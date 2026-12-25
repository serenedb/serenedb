//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/stacktrace.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"

namespace duckdb {

class StackTrace {
public:
	static std::string GetStacktracePointers(idx_t max_depth = 120);
	static std::string ResolveStacktraceSymbols(std::string_view pointers);

	inline static std::string GetStackTrace(idx_t max_depth = 120) {
		return ResolveStacktraceSymbols(GetStacktracePointers(max_depth));
	}
};

} // namespace duckdb
