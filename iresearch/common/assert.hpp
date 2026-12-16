//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/assert.hpp
//
//
//===----------------------------------------------------------------------===//

#include "iresearch/common/winapi.hpp"

#pragma once

// clang-format off
#if ( \
    /* Not a debug build */ \
    !defined(DEBUG) && \
    /* FORCE_ASSERT is not set (enables assertions even on release mode when set to true) */ \
    !defined(DUCKDB_FORCE_ASSERT) && \
    /* The project is not compiled for Microsoft Visual Studio */ \
    !defined(__MVS__) \
)
// clang-format on

//! On most builds, NDEBUG is defined, turning the assert call into a NO-OP
//! Only the 'else' condition is supposed to check the assertions
#include <assert.h>
#define D_ASSERT assert
namespace duckdb {
[[noreturn]] DUCKDB_API void DuckDBAssertInternal(const char *condition_name, const char *file, int linenr);
}
#define D_ASSERT_V(condition) D_ASSERT(condition)

#else
namespace duckdb {
[[noreturn]] DUCKDB_API void DuckDBAssertInternal(const char *condition_name, const char *file, int linenr);
}

// Check the condition at the call site; only invoke the out-of-line helper
// when it fails. This keeps the successful path free of argument setup and
// function-call overhead -- the overwhelmingly common case.
#define D_ASSERT(condition)                                                                                            \
	do {                                                                                                               \
		if (!(condition)) [[unlikely]] {                                                                               \
			duckdb::DuckDBAssertInternal(#condition, __FILE__, __LINE__);                                              \
		}                                                                                                              \
	} while (false)
#define D_ASSERT_IS_ENABLED

#include "iresearch/common/fault_points.hpp"

namespace duckdb {
inline bool DebugVerifyEnabled() {
	SDB_IF_FAILURE("debug_verification") {
		return true;
	}
	return false;
}
} // namespace duckdb

#define DUCKDB_DEBUG_VERIFY_ENABLED() ::duckdb::DebugVerifyEnabled()

// Place at the top of any Verify() method body
// (inside #ifdef D_ASSERT_IS_ENABLED) to respect the global toggle.
#define DUCKDB_DEBUG_VERIFY_GUARD()                                                                                    \
	do {                                                                                                               \
		if (!DUCKDB_DEBUG_VERIFY_ENABLED()) [[likely]] {                                                               \
			return;                                                                                                    \
		}                                                                                                              \
	} while (false)

#define D_ASSERT_V(condition)                                                                                          \
	do {                                                                                                               \
		if (DUCKDB_DEBUG_VERIFY_ENABLED() && !(condition)) [[unlikely]] {                                              \
			duckdb::DuckDBAssertInternal(#condition, __FILE__, __LINE__);                                              \
		}                                                                                                              \
	} while (false)

#endif

//! Force assertion implementation, which always asserts whatever build type is used.
#define ALWAYS_ASSERT(condition)                                                                                       \
	do {                                                                                                               \
		if (!(condition)) [[unlikely]] {                                                                               \
			duckdb::DuckDBAssertInternal(#condition, __FILE__, __LINE__);                                              \
		}                                                                                                              \
	} while (false)
