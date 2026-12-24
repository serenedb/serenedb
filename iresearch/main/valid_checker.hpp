//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/valid_checker.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/constants.hpp"
#include "iresearch/common/atomic.hpp"
#include "iresearch/common/exception.hpp"
#include <absl/synchronization/mutex.h>

#include <string>
#include <string_view>

namespace duckdb {
class DatabaseInstance;

//! Remembers the fatal error after which the instance refuses every statement
class ValidChecker {
public:
	explicit ValidChecker(DatabaseInstance &db);

	DUCKDB_API static ValidChecker &Get(DatabaseInstance &db);

	//! Refuses all further statements when an error of this type leaves the instance in an unknown state
	DUCKDB_API void Failed(ExceptionType type, std::string_view error);
	DUCKDB_API bool IsInvalidated() const;
	//! Throws the error that made the instance refuse statements
	DUCKDB_API void Check();

private:
	absl::Mutex invalidate_lock;
	//! The message invalidating the database instance.
	std::string invalidated_msg;
	//! The database instance.
	DatabaseInstance &db;
	//! Set to true when encountering a fatal exception.
	std::atomic<bool> is_invalidated;
};

} // namespace duckdb
