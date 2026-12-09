//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/types/row/packed_keys.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/types/row/key_type_axis.hpp"
#include "iresearch/common/types/row/tuple_data_layout.hpp"
#include "iresearch/common/types/row/tuple_data_states.hpp"

#include <array>

namespace duckdb {

class PackedKeys {
public:
	static constexpr idx_t MAXIMUM_WORDS = 8;
	static constexpr idx_t MAXIMUM_WIDTH = MAXIMUM_WORDS * sizeof(uint64_t);
	static constexpr idx_t MAXIMUM_KEYS = MAXIMUM_WIDTH;

	static bool Supported(const TupleDataLayout &layout, idx_t key_count, idx_t begin, idx_t end);

	PackedKeys(const TupleDataLayout &layout, idx_t key_count, idx_t begin, idx_t end, optional_idx hash_offset,
	           bool validity_words);

	idx_t Begin() const {
		return begin;
	}
	idx_t Words() const {
		return words;
	}
	idx_t Stride() const {
		return stride;
	}
	idx_t Tail() const {
		return tail;
	}
	uint64_t FirstWordMask() const {
		return first_word_mask;
	}
	bool ValidityWords() const {
		return validity_words;
	}
	uint64_t ValidityMask() const {
		return validity_mask;
	}
	idx_t ImagesSize(idx_t count) const {
		return count * stride;
	}

	const_data_ptr_t Pack(const vector<TupleDataVectorFormat> &formats, const sel_t *rows, idx_t count,
	                      data_ptr_t buffer, uint64_t validity[], hash_t hashes[], bool compute_hashes) const;

	template <idx_t WORDS>
	static inline bool Equal(const_data_ptr_t a, const_data_ptr_t b, const idx_t tail, const uint64_t first_word_mask) {
		if constexpr (WORDS == 1) {
			return ((Load<uint64_t>(a) ^ Load<uint64_t>(b)) & first_word_mask) == 0;
		} else {
			auto difference = Load<uint64_t>(a + tail) ^ Load<uint64_t>(b + tail);
			for (idx_t word = 0; word + 1 < WORDS; word++) {
				const auto offset = word * sizeof(uint64_t);
				difference |= Load<uint64_t>(a + offset) ^ Load<uint64_t>(b + offset);
			}
			return difference == 0;
		}
	}

	template <idx_t WORDS>
	static inline void Copy(const data_ptr_t target, const_data_ptr_t source, const idx_t tail) {
		static_assert(WORDS > 1, "an image of one word or less is narrower than a word");
		for (idx_t word = 0; word + 1 < WORDS; word++) {
			const auto offset = word * sizeof(uint64_t);
			Store<uint64_t>(Load<uint64_t>(source + offset), target + offset);
		}
		Store<uint64_t>(Load<uint64_t>(source + tail), target + tail);
	}

	using WordsAxis = irs::ArrayAxis<std::array<idx_t, MAXIMUM_WORDS> {1, 2, 3, 4, 5, 6, 7, 8}>;
	using KeyAxis = FixedKeyTypeAxis<>;

private:
	vector<PhysicalType> types;
	vector<idx_t> offsets;
	idx_t begin;
	idx_t width;
	idx_t words;
	idx_t stride;
	idx_t tail;
	uint64_t first_word_mask;
	bool validity_in_images;
	bool validity_words;
	uint64_t validity_mask;
	optional_idx hash_offset;
};

} // namespace duckdb
