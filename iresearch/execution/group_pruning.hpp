//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/group_pruning.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/random_engine.hpp"
#include "iresearch/common/types/hugeint.hpp"
#include "iresearch/execution/aggregate_hashtable.hpp"

#include <atomic>

namespace duckdb {

enum class PrunedAmount : uint8_t { COUNT, SUM, WIDE_SUM };

class GroupPruning {
public:
	GroupPruning(PrunedAmount amount_p, idx_t state_offset_p, idx_t limit_p, int64_t minimum_p, bool strict_p)
	    : amount(amount_p), strict(strict_p), state_offset(state_offset_p), limit(limit_p), minimum(minimum_p),
	      floor(minimum_p) {
	}

	template <PrunedAmount AMOUNT>
	static int64_t AmountAt(const const_data_ptr_t state) {
		if constexpr (AMOUNT == PrunedAmount::WIDE_SUM) {
			const auto sum = Load<hugeint_t>(state);
			const auto maximum = NumericLimits<int64_t>::Maximum();
			return sum.upper != 0 || sum.lower > uint64_t(maximum) ? maximum : int64_t(sum.lower);
		} else {
			return Load<int64_t>(state);
		}
	}
	template <PrunedAmount AMOUNT>
	int64_t Amount(const const_data_ptr_t row) const {
		return AmountAt<AMOUNT>(row + state_offset);
	}
	int64_t Amount(const const_data_ptr_t row) const {
		return amount == PrunedAmount::WIDE_SUM ? Amount<PrunedAmount::WIDE_SUM>(row) : Amount<PrunedAmount::COUNT>(row);
	}

	int64_t Floor() const {
		return floor.load(std::memory_order_relaxed);
	}
	bool DropsTies(const int64_t proven) const {
		return strict && proven != NumericLimits<int64_t>::Maximum();
	}
	void RaiseFloor(int64_t proven) {
		AtomicMax(floor, proven, std::memory_order_relaxed);
	}
	void RaiseFloor(const GroupedAggregateHashTable &table);
	int64_t NthLargest(const data_ptr_t rows[], idx_t count, int64_t amounts[]) const;

	double MeanAmount(idx_t sink_rows, idx_t rows) const;

	void Reset();

	const PrunedAmount amount;
	const bool strict;
	const idx_t state_offset;
	const idx_t limit;

private:
	const int64_t minimum;
	std::atomic<int64_t> floor;
	std::atomic<double> sampled_amount {0};
	std::atomic<idx_t> sampled_rows {0};
};

class TopCandidates {
public:
	explicit TopCandidates(GroupPruning &pruning_p) : pruning(pruning_p) {
	}

	void Reset(idx_t partition_rows);
	void Offer(const data_ptr_t group_rows[], const data_ptr_t row_locations[], idx_t count);
	bool GaveUp() const {
		return gave_up;
	}
	void Refresh() {
		if (!gave_up && row_count >= pruning.limit) {
			Shrink();
		}
	}
	idx_t Finish();
	data_ptr_t *Rows() {
		return rows.get();
	}

private:
	idx_t FirstCompaction() const {
		return MaxValue<idx_t>(4 * pruning.limit, 2 * STANDARD_VECTOR_SIZE);
	}
	void Compact();
	void Shrink();

	GroupPruning &pruning;
	idx_t maximum = 0;
	idx_t capacity = 0;
	std::unique_ptr<data_ptr_t[]> rows;
	std::unique_ptr<int64_t[]> amounts;
	idx_t row_count = 0;
	idx_t retained = 0;
	idx_t next_compaction = 0;
	bool filtering = false;
	bool distinct = true;
	bool gave_up = false;
};

struct WideBins {
	using Word = uint32_t;
	static constexpr idx_t BINS_PER_WORD = 1;
	static constexpr uint32_t MAXIMUM = NumericLimits<uint32_t>::Maximum();

	static void Add(Word words[], const uint32_t bin, const uint64_t amount) {
		words[bin] = uint32_t(MinValue<uint64_t>(words[bin] + amount, MAXIMUM));
	}
	static uint32_t Get(const Word words[], const uint32_t bin) {
		return words[bin];
	}
};

struct PackedBins {
	using Word = uint64_t;
	static constexpr idx_t BINS_PER_WORD = 32;
	static constexpr uint32_t MAXIMUM = 3;

	static void Add(Word words[], const uint32_t bin, const uint64_t amount) {
		auto &word = words[bin / BINS_PER_WORD];
		const auto shift = bin % BINS_PER_WORD * 2;
		const auto load = uint32_t(word >> shift) & MAXIMUM;
		const auto sum = uint32_t(MinValue<uint64_t>(load + amount, MAXIMUM));
		word ^= uint64_t(load ^ sum) << shift;
	}
	static uint32_t Get(const Word words[], const uint32_t bin) {
		return uint32_t(words[bin / BINS_PER_WORD] >> (bin % BINS_PER_WORD * 2)) & MAXIMUM;
	}
	static idx_t KeptLoad(const std::vector<Word> &words, uint64_t low);
};

class RowBins {
public:
	RowBins(GroupPruning &pruning, const TupleDataLayout &layout);

	double RowsPerGroup(TupleDataCollection &data);
	bool Prepare(idx_t row_count, double mean_amount, double group_rows, bool may_pack, idx_t positions);
	bool Packed() const {
		return packed;
	}
	idx_t KeptRows(idx_t row_count) const;
	bool MergeHeaviestFirst();
	void MergeRest() {
		round = Round::REST;
	}
	void MergeAll() {
		round = Round::ALL;
	}

	bool KnowsPositions() const {
		return positional;
	}
	void Add(TupleDataCollection &collection, bool at_positions);
	void Add(optional_idx position, const data_ptr_t rows[], idx_t count);
	idx_t Keep(optional_idx position, const data_ptr_t rows[], idx_t count, validity_t kept[],
	           validity_t dropped[]) const;

private:
	enum class Round : uint8_t { ALL, HEAVIEST, REST };
	struct Loads {
		uint64_t low;
		uint64_t high;
		bool drops_lower;
	};

	bool Prunes(idx_t row_count, double mean_amount, double group_rows, bool may_pack);
	uint64_t Threshold() const;
	Loads MergedLoads(uint32_t maximum) const;
	template <class BINS, bool POSITIONAL, class AMOUNT>
	void AddRows(typename BINS::Word words[], uint32_t bins_of_rows[], const data_ptr_t rows[], idx_t count,
	             AMOUNT &&amount_of);
	template <class BINS>
	void AddRows(typename BINS::Word words[], optional_idx position, const data_ptr_t rows[], idx_t count);
	template <class BINS>
	idx_t KeepRows(const typename BINS::Word words[], optional_idx position, const data_ptr_t rows[], idx_t count,
	               validity_t kept[], validity_t dropped[]) const;

	GroupPruning &pruning;
	const idx_t hash_offset;
	Round round = Round::ALL;
	bool packed = false;
	bool positional = false;
	uint32_t heaviest_load = 0;
	idx_t bits = 0;
	idx_t amount_shift = 0;
	double mean_load = 0;
	std::vector<uint32_t> wide_words;
	std::vector<uint64_t> packed_words;
	std::vector<uint32_t> sorted_loads;
	std::unique_ptr<uint32_t[]> row_bins;
	idx_t row_bins_capacity = 0;
	uint64_t chunk_amounts[STANDARD_VECTOR_SIZE];
	std::vector<hash_t> sampled_hashes;
	RandomEngine random;
};

} // namespace duckdb
