//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/swar.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/bit_utils.hpp"
#include "iresearch/common/bswap.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/common/vector.hpp"

namespace duckdb {

//! SWAR primitives over the eight bytes of a uint64_t, the masks flag a byte by setting its high bit
struct SwarWord {
	static constexpr idx_t SIZE = sizeof(uint64_t);
	static constexpr uint64_t LSB = 0x0101010101010101ULL;
	static constexpr uint64_t MSB = 0x8080808080808080ULL;
	static constexpr uint64_t LOW7 = 0x7F7F7F7F7F7F7F7FULL;

	//! A word with every byte set to `byte`
	static inline uint64_t Repeat(uint8_t byte) {
		return LSB * byte;
	}

	//! Flags every byte of `word` that is zero, exact for all byte values
	static inline uint64_t ZeroBytes(uint64_t word) {
		return ~(((word & LOW7) + LOW7) | word) & MSB;
	}

	//! Flags every zero byte of `word` and possibly bytes above one, cheaper than ZeroBytes for callers that verify
	static inline uint64_t MaybeZeroBytes(uint64_t word) {
		return (word - LSB) & ~word & MSB;
	}

	//! Whether no byte of `word` has its high bit set
	static inline bool IsAscii(uint64_t word) {
		return (word & MSB) == 0;
	}

	static inline uint64_t LowerAscii(uint64_t word) {
		return word | (Letters(word, 'A') >> 2);
	}

	static inline uint64_t UpperAscii(uint64_t word) {
		return word ^ (Letters(word, 'a') >> 2);
	}

	//! Sums up the individual bytes of `word`, only valid if the sum does not exceed 255
	static inline idx_t SumBytes(uint64_t word) {
		return static_cast<idx_t>((word * LSB) >> 56);
	}

	//! The number of flagged bytes in a mask
	static inline idx_t CountFlagged(uint64_t mask) {
		// every flagged byte has its high bit set, shifted down each byte is a zero or a one
		return SumBytes(mask >> 7);
	}

	//! The index (in memory order) of the first flagged byte in a mask
	static inline idx_t FirstFlagged(uint64_t mask) {
#if DUCKDB_IS_BIG_ENDIAN
		return CountZeros<uint64_t>::Leading(mask) / 8;
#else
		return CountZeros<uint64_t>::Trailing(mask) / 8;
#endif
	}

	//! Packs the flags of a mask into the low eight bits, byte i (in memory order) to bit i
	static inline uint64_t PackFlags(uint64_t mask) {
#if DUCKDB_IS_BIG_ENDIAN
		mask = BSwap(mask);
#endif
		return ((mask >> 7) * PACK_MULTIPLIER) >> 56;
	}

private:
	//! Moves the flag of byte i to bit 56 + i
	static constexpr uint64_t PACK_MULTIPLIER = 0x0102040810204080ULL;

	static inline uint64_t Letters(uint64_t word, uint8_t first) {
		const auto low = word & LOW7;
		return (low + Repeat(static_cast<uint8_t>(0x80 - first))) &
		       ~(low + Repeat(static_cast<uint8_t>(0x80 - first - 26))) & ~word & MSB;
	}
};

} // namespace duckdb
