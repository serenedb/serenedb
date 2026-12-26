////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/common/winapi.hpp"
#include "iresearch/common/typedefs.hpp"

namespace duckdb {

template <bool IS_ENABLED>
struct MemorySafety {
#ifdef DEBUG
	// In DEBUG mode safety is always on
	static constexpr bool ENABLED = true;
#else
	static constexpr bool ENABLED = IS_ENABLED;
#endif
};

//! Reports a violated safety check. Building the exception - not the throw - is what pushes an accessor past the
//! inliner's budget, so it is kept out-of-line here and the accessors stay small enough to inline into their callers.
//! The message is not a parameter: passing a string literal makes the failing branch materialise the literal's
//! address, which the machine outliner folds into a call, which forces a frame setup, which in turn makes the branch
//! large enough to be split off as a named `.cold` fragment. With no literal to materialise the branch stays a bare
//! tail call and no such fragment - nor its symbol - is emitted.
[[noreturn]] DUCKDB_API void ThrowOptionalPointerNotSet();

} // namespace duckdb
