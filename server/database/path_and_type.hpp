//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/database_path_and_type.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <string>
#include "server/database/config.hpp"

namespace duckdb {

class QueryContext;

struct DBPathAndType {
	static std::string ExtensionPrefix(const std::string &path);
	//! Parse database extension type and rest of path from combined form (type:path)
	static void ExtractExtensionPrefix(std::string &path, std::string &db_type);
	//! Check the magic bytes of a file and set the database type.
	static void CheckMagicBytes(QueryContext context, FileSystem &fs, std::string &path, std::string &db_type);

	//! Run ExtractExtensionPrefix followed by CheckMagicBytes.
	static void ResolveDatabaseType(FileSystem &fs, std::string &path, std::string &db_type);
};
} // namespace duckdb
