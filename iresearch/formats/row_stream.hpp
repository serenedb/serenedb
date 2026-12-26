//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/formats/row_stream.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/formats/row_ranges.hpp"
#include "iresearch/main/client_context.hpp"

namespace duckdb {

inline std::shared_ptr<RowSource> FindRowStream(const ClientContext &context, std::string_view path) {
	const auto &stream = context.row_stream;
	return stream.path == path ? stream.source : nullptr;
}

} // namespace duckdb
