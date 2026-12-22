//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/exception/parser_exception.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/error/query_location.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"

namespace duckdb {

class ParserException : public Exception {
public:
	DUCKDB_API explicit ParserException(std::string_view msg);

	DUCKDB_API explicit ParserException(const irs::containers::NodeHashMap<std::string, std::string> &extra_info, std::string_view msg);

	template <typename... ARGS>
	explicit ParserException(std::string_view msg, ARGS &&...params)
	    : ParserException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}
	template <typename... ARGS>
	explicit ParserException(QueryLocation error_location, std::string_view msg, ARGS &&...params)
	    : ParserException(Exception::InitializeExtraInfo(error_location),
	                      ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}

	static ParserException SyntaxError(std::string_view query, std::string_view error_message,
	                                   QueryLocation error_location);
};

} // namespace duckdb
