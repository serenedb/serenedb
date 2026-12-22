//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_storage.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/catalog/storage_extension.hpp"

namespace duckdb {

class PostgresStorageExtension : public StorageExtension {
public:
	PostgresStorageExtension();
};

} // namespace duckdb
