////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <assert.h>

#include <atomic>

namespace duckdb {

[[noreturn]] void DuckDBAssertInternal(const char* condition_name,
                                       const char* file, int linenr);

#ifdef DEBUG
//! Whether Verify() of chunks, vectors and plans checks anything, set by
//! `SET debug_verification`: plans stay readable and tests fast without it
inline std::atomic<bool> g_debug_verify_enabled = false;
#endif

}  // namespace duckdb

//! Checks in every build
#define ALWAYS_ASSERT(condition)                                    \
  do {                                                              \
    if (!(condition)) [[unlikely]] {                                \
      duckdb::DuckDBAssertInternal(#condition, __FILE__, __LINE__); \
    }                                                               \
  } while (false)

#ifdef DEBUG

#define D_ASSERT ALWAYS_ASSERT

#define DUCKDB_DEBUG_VERIFY_ENABLED() \
  ::duckdb::g_debug_verify_enabled.load(std::memory_order_relaxed)

//! The first line of a Verify()
#define DUCKDB_DEBUG_VERIFY_GUARD()                  \
  do {                                               \
    if (!DUCKDB_DEBUG_VERIFY_ENABLED()) [[likely]] { \
      return;                                        \
    }                                                \
  } while (false)

//! Checks only when Verify() does
#define D_ASSERT_V(condition)            \
  do {                                   \
    if (DUCKDB_DEBUG_VERIFY_ENABLED()) { \
      ALWAYS_ASSERT(condition);          \
    }                                    \
  } while (false)

#else

#define D_ASSERT assert
#define D_ASSERT_V assert

#endif
