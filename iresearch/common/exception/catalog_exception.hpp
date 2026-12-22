//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/exception/catalog_exception.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/exception.hpp"
#include <vector>
#include <string>
#include "iresearch/common/enums/catalog_type.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/query_location.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"

namespace duckdb {
struct EntryLookupInfo;

class CatalogException : public Exception {
public:
	DUCKDB_API explicit CatalogException(const std::string &msg);

	DUCKDB_API explicit CatalogException(const irs::containers::NodeHashMap<std::string, std::string> &extra_info, const std::string &msg);

	template <typename... ARGS>
	explicit CatalogException(const std::string &msg, ARGS &&...params)
	    : CatalogException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}

	template <typename... ARGS>
	explicit CatalogException(QueryLocation error_location, const std::string &msg, ARGS &&...params)
	    : CatalogException(Exception::InitializeExtraInfo(error_location),
	                       ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}

	static CatalogException MissingEntry(const EntryLookupInfo &lookup_info, std::string_view suggestion);
	static CatalogException MissingEntry(CatalogType type, const Identifier &name, std::string_view suggestion);
	static CatalogException MissingEntry(std::string_view type, const Identifier &name,
	                                     const std::vector<Identifier> &suggestions);
	static CatalogException EntryAlreadyExists(CatalogType type, const Identifier &name);
	static CatalogException MissingObject(CatalogType type, const Identifier &name);
	static CatalogException MissingPreparedStatement(const Identifier &name);
	static CatalogException DuplicatePreparedStatement(const Identifier &name);
};

} // namespace duckdb
