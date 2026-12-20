//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/ie_join_union.hpp
//
//===----------------------------------------------------------------------===//
#pragma once
#include "iresearch/execution/operator/join/physical_range_join.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/common/types/column/column_data_scan_states.hpp"
#include "iresearch/common/vector/flat_vector.hpp"

namespace duckdb {

template <typename T, typename VECTOR_TYPE = T>
class IEJoinCursor {
public:
	explicit IEJoinCursor(ColumnDataCollection &collection) : collection(collection) {
		collection.InitializeScan(state);
		collection.InitializeScanChunk(state, chunk);
	}

	//! The row count of the paged collection
	idx_t size() const { //	NOLINT
		return collection.Count();
	}

	//! Read a typed cell
	const T &operator[](idx_t row_idx) {
		auto index = Seek(row_idx);
		const auto &source = chunk.data[0];
		const auto data_ptr = reinterpret_cast<const T *>(FlatVector::GetData<VECTOR_TYPE>(source));
		return data_ptr[index];
	}

private:
	//! Is the scan in range?
	inline bool RowIsVisible(idx_t row_idx) const {
		return (row_idx < state.next_row_index && state.current_row_index <= row_idx);
	}
	//! The offset of the row in the given state
	inline sel_t RowOffset(idx_t row_idx) const {
		D_ASSERT(RowIsVisible(row_idx));
		return UnsafeNumericCast<sel_t>(row_idx - state.current_row_index);
	}
	//! Scan the next chunk
	inline bool Scan() {
		return collection.Scan(state, chunk);
	}
	//! Seek to the given row
	inline idx_t Seek(idx_t row_idx) {
		if (!RowIsVisible(row_idx)) {
			collection.Seek(row_idx, state, chunk);
		}
		return RowOffset(row_idx);
	}

	//! The pageable data
	const ColumnDataCollection &collection;
	//! The state used for reading the collection
	ColumnDataScanState state;
	//! The data chunk read into
	DataChunk chunk;
};

struct IEJoinUnion {
	using SortedTable = PhysicalRangeJoin::GlobalSortedTable;
	using ChunkRange = std::pair<idx_t, idx_t>;

	//	Comparison utilities
	static bool IsStrictComparison(ExpressionType comparison) {
		switch (comparison) {
		case ExpressionType::COMPARE_LESSTHAN:
		case ExpressionType::COMPARE_GREATERTHAN:
			return true;
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
			return false;
		default:
			throw InternalException("Unimplemented comparison type for IEJoin!");
		}
	}

	static idx_t AppendKey(ExecutionContext &context, InterruptState &interrupt, SortedTable &table,
	                       ExpressionExecutor &executor, SortedTable &marked, int64_t increment, int64_t rid,
	                       const ChunkRange &range);

	static std::unique_ptr<ColumnDataCollection> ExtractColumn(SortedTable &table, idx_t col_idx,
	                                                      BufferManager &buffer_manager);

	class UnionIterator {
	public:
		explicit UnionIterator(SortedTable &table) : rows(*table.sorted) {
		}

		const irs::ordering::WordRow &operator*() {
			return rows.At(index);
		}

		irs::SortedRows::Reader rows;
		idx_t index = 0;
	};

	IEJoinUnion(SortedTable &l2, ColumnDataCollection &li, ColumnDataCollection &p,
	            const std::vector<JoinCondition> &conditions, const ChunkRange &chunks);

	static void InitializeTables(ClientContext &client, const PhysicalComparisonJoin &op,
	                             const std::vector<JoinCondition> &conditions, std::unique_ptr<SortedTable> &l1,
	                             std::unique_ptr<SortedTable> &l2);

	//! Start the current row.
	//! Returns false if there are no more rows to process
	bool NextRow();

	//! Finish this row and move to the next one.
	//! Returns false if there are no more rows to process
	bool FinishRow() {
		++i;
		return NextRow();
	}

	//! Inverted loop
	idx_t JoinBlocks(std::vector<idx_t> &lsel, std::vector<idx_t> &rsel);

	//! B
	std::vector<validity_t> bit_array;
	ValidityMask bit_mask;
	//! Bloom Filter
	static constexpr idx_t BLOOM_CHUNK_BITS = 1024;
	idx_t bloom_count;
	std::vector<validity_t> bloom_array;
	ValidityMask bloom_filter;

	//! Iteration state
	idx_t n;
	idx_t i;
	idx_t n_j;
	idx_t j;
	const irs::RowFormat::Plan::Keys keys;
	const bool strict;
	UnionIterator op2;
	UnionIterator off2;
	int64_t lrid = std::numeric_limits<int64_t>::max();

	//! ANTI JOIN bookmark
	idx_t anti_i;

	//! Li
	IEJoinCursor<int64_t> li;
	//! P
	IEJoinCursor<idx_t, int64_t> p;
};

} // namespace duckdb
