//===----------------------------------------------------------------------===//
//                         DuckDB
//
// parquet_bloom_block.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/typedefs.hpp"
#include "iresearch/utils/simd.hpp"

namespace duckdb {

// see https://github.com/apache/parquet-format/blob/master/BloomFilter.md
struct ParquetBloomBlock {
	using Lanes = irs::simd::U32x8;

	uint32_t words[irs::simd::kLanes<Lanes>];

	static idx_t IndexOf(uint64_t hash, idx_t block_count) {
		return ((hash >> 32) * block_count) >> 32;
	}

	static Lanes Mask(uint64_t hash) {
		constexpr Lanes SALT = {0x47b6137bU, 0x44974d91U, 0x8824ad5bU, 0xa2b7289dU,
		                        0x705495c7U, 0x2df1424bU, 0x9efc4947U, 0x5c6bfb31U};
		const Lanes bits = ((Lanes {} + static_cast<uint32_t>(hash)) * SALT) >> 27U;
		return irs::simd::ShiftEachUp<Lanes>(Lanes {} + 1U, bits);
	}

	void Insert(uint64_t hash) {
		irs::simd::Store<Lanes>(words, irs::simd::Load<Lanes>(words) | Mask(hash));
	}

	bool Check(uint64_t hash) const {
		const auto mask = Mask(hash);
		return irs::simd::AllLanes((irs::simd::Load<Lanes>(words) & mask) == mask);
	}
};

} // namespace duckdb
