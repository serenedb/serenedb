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
#include <absl/synchronization/mutex.h>

namespace duckdb {
class MetaTransaction;

class ValidChecker {
public:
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
	std::atomic<bool> is_invalidated = false;
	std::string invalidated_msg;
};

} // namespace duckdb
