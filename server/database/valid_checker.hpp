//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/valid_checker.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include <absl/synchronization/mutex.h>

namespace duckdb {
class AttachedDatabase;
class DatabaseInstance;
class MetaTransaction;

class ValidChecker {
public:
	enum class Scope { DATABASE, TRANSACTION };
	ValidChecker(DatabaseInstance &db, Scope scope);

	DUCKDB_API static ValidChecker &Get(DatabaseInstance &db);
	DUCKDB_API static ValidChecker &Get(AttachedDatabase &db);
	DUCKDB_API static ValidChecker &Get(MetaTransaction &transaction);

	DUCKDB_API void Invalidate(std::string error);
	DUCKDB_API bool IsInvalidated();
	DUCKDB_API std::string InvalidatedMessage();

	template <class T>
	static bool IsInvalidated(T &o) {
		return Get(o).IsInvalidated();
	}
	template <class T>
	static void Invalidate(T &o, std::string error) {
		Get(o).Invalidate(std::move(error));
	}

	template <class T>
	static std::string InvalidatedMessage(T &o) {
		return Get(o).InvalidatedMessage();
	}

private:
	absl::Mutex invalidate_lock;
	//! Set to true when encountering a fatal exception.
	std::atomic<bool> is_invalidated;
	//! The message invalidating the database instance.
	std::string invalidated_msg;
	//! The database instance.
	DatabaseInstance &db;
	//! Which scope this checker represents — controls whether the
	//! disable_database_invalidation setting gates IsInvalidated.
	const Scope scope;
};

} // namespace duckdb
