//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/enums/catalog_type.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/constants.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Catalog Types
//===--------------------------------------------------------------------===//
enum class CatalogType : uint8_t {
	INVALID = 0,
	TABLE_ENTRY = 1,
	SCHEMA_ENTRY = 2,
	VIEW_ENTRY = 3,
	INDEX_ENTRY = 4,
	PREPARED_STATEMENT = 5,
	SEQUENCE_ENTRY = 6,
	COLLATION_ENTRY = 7,
	TYPE_ENTRY = 8,
	DATABASE_ENTRY = 9,
	COORDINATE_SYSTEM_ENTRY = 10,
	TRIGGER_ENTRY = 11,

	TOKENIZER_ENTRY = 228,
	ROLE_ENTRY = 229,
	FOREIGN_SERVER_ENTRY = 230,
	SUBSCRIPTION_ENTRY = 231,
	REPLICATION_ORIGIN_ENTRY = 232,
	JOB_ENTRY = 233,
	TABLESPACE_ENTRY = 234,
	FOREIGN_DATA_WRAPPER_ENTRY = 235,

	// functions
	TABLE_FUNCTION_ENTRY = 25,
	SCALAR_FUNCTION_ENTRY = 26,
	AGGREGATE_FUNCTION_ENTRY = 27,
	PRAGMA_FUNCTION_ENTRY = 28,
	COPY_FUNCTION_ENTRY = 29,
	MACRO_ENTRY = 30,
	TABLE_MACRO_ENTRY = 31,
	WINDOW_FUNCTION_ENTRY = 32,

	// version info
	DELETED_ENTRY = 51,
	RENAMED_ENTRY = 52,

	// secrets
	SECRET_ENTRY = 71,
	SECRET_TYPE_ENTRY = 72,
	SECRET_FUNCTION_ENTRY = 73,

	// dependency info
	DEPENDENCY_ENTRY = 100

};

DUCKDB_API std::string_view CatalogTypeToString(CatalogType type);
DUCKDB_API std::string_view CatalogTypeToNoun(CatalogType type);
int CatalogTypeUndefinedCode(CatalogType type);
int CatalogTypeDuplicateCode(CatalogType type);

} // namespace duckdb
