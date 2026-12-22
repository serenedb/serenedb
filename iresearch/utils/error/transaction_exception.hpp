//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/exception/transaction_exception.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/error/exception.hpp"

namespace duckdb {
class TransactionException : public Exception {
public:
	DUCKDB_API explicit TransactionException(std::string_view msg);
	DUCKDB_API explicit TransactionException(const irs::containers::NodeHashMap<std::string, std::string> &extra_info, std::string_view msg);

	template <typename... ARGS>
	explicit TransactionException(std::string_view msg, ARGS &&...params)
	    : TransactionException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}

	template <typename... ARGS>
	explicit TransactionException(const irs::containers::NodeHashMap<std::string, std::string> &extra_info, std::string_view msg,
	                              ARGS &&...params)
	    : TransactionException(extra_info, ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}
};
} // namespace duckdb
