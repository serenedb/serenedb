//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/exception/binder_exception.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/types/identifier.hpp"
#include "iresearch/utils/error/query_location.hpp"
#include <vector>

namespace duckdb {

class BinderException : public Exception {
public:
	DUCKDB_API explicit BinderException(const std::string &msg);

	DUCKDB_API explicit BinderException(const irs::containers::NodeHashMap<std::string, std::string> &extra_info, const std::string &msg);

	template <typename... ARGS>
	explicit BinderException(const std::string &msg, ARGS &&...params)
	    : BinderException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}

	template <typename... ARGS>
	explicit BinderException(QueryLocation error_location, const std::string &msg, ARGS &&...params)
	    : BinderException(Exception::InitializeExtraInfo(error_location),
	                      ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}

	static BinderException ColumnNotFound(const Identifier &name, const std::vector<Identifier> &similar_bindings,
	                                      QueryLocation error_location = QueryLocation());
	static BinderException NoMatchingFunction(const Identifier &catalog_name, const Identifier &schema_name,
	                                          const Identifier &name, const std::string &call,
	                                          const std::vector<std::string> &candidates);
	static BinderException Unsupported(QueryLocation error_location, const std::string &message);
	static BinderException MissingPreparedStatement(const Identifier &name);
};

} // namespace duckdb
