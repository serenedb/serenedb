//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/exception/conversion_exception.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/error/query_location.hpp"

namespace duckdb {
class ConversionException : public Exception {
public:
	DUCKDB_API explicit ConversionException(const std::string &msg);

	DUCKDB_API explicit ConversionException(QueryLocation error_location, const std::string &msg);

	DUCKDB_API explicit ConversionException(const irs::containers::NodeHashMap<std::string, std::string> &extra_info, const std::string &msg);

	template <typename... ARGS>
	explicit ConversionException(const std::string &msg, ARGS &&...params)
	    : ConversionException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}

	template <typename... ARGS>
	explicit ConversionException(QueryLocation error_location, const std::string &msg, ARGS &&...params)
	    : ConversionException(error_location, ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}
};
} // namespace duckdb
