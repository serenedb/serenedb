//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/formats/csv_simd.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/read_within_page.hpp"
#include "iresearch/common/typedefs.hpp"

#include <simdjson/builtin.h>

#include <bit>
#include <cstring>
#include <string_view>
#include <type_traits>
#include <utility>

namespace duckdb {

static constexpr idx_t CSV_BLOCK_BYTES = 64;

inline uint64_t CsvSpread(uint64_t bit) {
	return uint64_t(0) - bit;
}

#include "iresearch/formats/block_vector.inl"

#if SIMDJSON_BUILTIN_IMPLEMENTATION_IS(fallback) || SIMDJSON_BUILTIN_IMPLEMENTATION_IS(rvv_vls)

struct CsvVector {
	CsvVector() : bytes {} {
	}

	explicit CsvVector(const char *block) {
		memcpy(bytes, block, CSV_BLOCK_BYTES);
	}

	void Merge(const CsvVector &other) {
		for (idx_t i = 0; i < CSV_BLOCK_BYTES; i++) {
			bytes[i] = static_cast<char>(bytes[i] | other.bytes[i]);
		}
	}

	void MergeEqual(const CsvVector &block, char byte) {
		for (idx_t i = 0; i < CSV_BLOCK_BYTES; i++) {
			bytes[i] = static_cast<char>(bytes[i] | (block.bytes[i] == byte ? -1 : 0));
		}
	}

	bool Any() const {
		for (idx_t i = 0; i < CSV_BLOCK_BYTES; i++) {
			if (bytes[i]) {
				return true;
			}
		}
		return false;
	}

	uint64_t Equal(char byte) const {
		uint64_t result = 0;
		for (idx_t i = 0; i < CSV_BLOCK_BYTES; i++) {
			result |= static_cast<uint64_t>(bytes[i] == byte) << i;
		}
		return result;
	}

	template <class... BYTES>
	uint64_t EqualAny(BYTES... needles) const {
		uint64_t result = 0;
		for (idx_t i = 0; i < CSV_BLOCK_BYTES; i++) {
			result |= static_cast<uint64_t>(((bytes[i] == needles) || ...)) << i;
		}
		return result;
	}

	template <class... BYTES>
	bool ContainsAny(BYTES... needles) const {
		return EqualAny(needles...) != 0;
	}

	uint64_t NonAscii() const {
		uint64_t result = 0;
		for (idx_t i = 0; i < CSV_BLOCK_BYTES; i++) {
			result |= static_cast<uint64_t>(static_cast<uint8_t>(bytes[i]) >> 7) << i;
		}
		return result;
	}

	bool HasNonAscii() const {
		return NonAscii() != 0;
	}

	uint64_t Lookup(const uint8_t *low_nibbles, const uint8_t *high_nibbles) const {
		uint64_t result = 0;
		for (idx_t i = 0; i < CSV_BLOCK_BYTES; i++) {
			const auto value = static_cast<uint8_t>(bytes[i]);
			result |= static_cast<uint64_t>((low_nibbles[value & 0x0F] & high_nibbles[value >> 4]) != 0) << i;
		}
		return result;
	}

	char bytes[CSV_BLOCK_BYTES];
};

#else

using CsvVector = BlockVector<simdjson::builtin::simd::simd8, simdjson::builtin::simd::simd8x64>;

#endif

inline uint64_t BlockMask(idx_t available) {
	return available >= CSV_BLOCK_BYTES ? ~uint64_t(0) : (uint64_t(1) << available) - 1;
}

inline CsvVector LoadBlock(const char *block, idx_t available) {
	if (available >= CSV_BLOCK_BYTES) {
		return CsvVector(block);
	}
	if (const char *readable = ReadableWithinPage(block, CSV_BLOCK_BYTES)) {
		return CsvVector(readable);
	}
	char padded[CSV_BLOCK_BYTES];
	memset(padded, 0, CSV_BLOCK_BYTES);
	memcpy(padded, block, available);
	return CsvVector(padded);
}

template <class... BYTES>
idx_t FindLast(std::string_view data, BYTES... bytes) {
	idx_t end = data.size();
	for (; end >= CSV_BLOCK_BYTES; end -= CSV_BLOCK_BYTES) {
		if (const uint64_t hits = CsvVector(data.data() + end - CSV_BLOCK_BYTES).EqualAny(bytes...)) {
			return end - 1 - static_cast<idx_t>(std::countl_zero(hits));
		}
	}
	if (end) {
		if (const uint64_t hits = LoadBlock(data.data(), end).EqualAny(bytes...) & BlockMask(end)) {
			return CSV_BLOCK_BYTES - 1 - static_cast<idx_t>(std::countl_zero(hits));
		}
	}
	return std::string_view::npos;
}

} // namespace duckdb
