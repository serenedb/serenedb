//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/enums/debug_verification_mode.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/constants.hpp"

#include <atomic>

namespace duckdb {

enum class DebugVerificationMode : uint8_t {
	DEFAULT,
	NONE,
	VERIFY_VECTORS,
	VERIFY_SERIALIZATION,
	VERIFY_FUNCTIONS,
	VERIFY_COMPRESSION
};

//! What the process verifies, besides what its asserts check
inline constinit std::atomic<DebugVerificationMode> debug_verification_mode {DebugVerificationMode::NONE};

inline bool Verifies(DebugVerificationMode mode) {
	return debug_verification_mode.load(std::memory_order_relaxed) == mode;
}

} // namespace duckdb
