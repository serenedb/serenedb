//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/read_within_page.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/typedefs.hpp"

#include <cstdint>
#include <cstring>

#if defined(__has_feature)
#if __has_feature(address_sanitizer) || __has_feature(memory_sanitizer) || __has_feature(thread_sanitizer)
#define DUCKDB_READS_PAST_OBJECTS 0
#endif
#endif
#if !defined(DUCKDB_READS_PAST_OBJECTS) && (defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__))
#define DUCKDB_READS_PAST_OBJECTS 0
#endif
#if !defined(DUCKDB_READS_PAST_OBJECTS) && !defined(__GNUC__)
#define DUCKDB_READS_PAST_OBJECTS 0
#endif
#ifndef DUCKDB_READS_PAST_OBJECTS
#define DUCKDB_READS_PAST_OBJECTS 1
#endif

namespace duckdb {

static constexpr idx_t READ_WITHIN_PAGE_BYTES = 4096;

[[gnu::nonnull]] inline const char *ReadableWithinPage(const char *data, idx_t count) {
#if DUCKDB_READS_PAST_OBJECTS
	if (count <= READ_WITHIN_PAGE_BYTES &&
	    (reinterpret_cast<uintptr_t>(data) & (READ_WITHIN_PAGE_BYTES - 1)) <= READ_WITHIN_PAGE_BYTES - count) {
		const char *readable = data;
		asm("" : "+r"(readable) : "m"(*data));
		[[assume(readable != nullptr)]];
		return readable;
	}
#endif
	return nullptr;
}

} // namespace duckdb
