//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/ie_join_union.hpp
//
//===----------------------------------------------------------------------===//
#pragma once
#include <absl/functional/function_ref.h>
#include "iresearch/common/allocator.hpp"
#include "iresearch/common/limits.hpp"
#include "iresearch/execution/operator/join/physical_range_join.hpp"
#include "iresearch/utils/containers/bit_tree.hpp"
#include "iresearch/utils/containers/bitset.hpp"

namespace duckdb {

class IEJoinColumn {
public:
	static bool IsWide(const idx_t largest) {
		return largest > idx_t(NumericLimits<int32_t>::Maximum());
	}
	static idx_t BytesFor(const idx_t count, const idx_t largest) {
		return count * (IsWide(largest) ? sizeof(int64_t) : sizeof(int32_t));
	}

	void Initialize(Allocator &allocator, const idx_t count, const idx_t largest) {
		is_wide = IsWide(largest);
		if (count != 0) {
			data = allocator.Allocate(BytesFor(count, largest));
		}
	}

	int64_t operator[](const idx_t row) const {
		return is_wide ? Load<int64_t>(data.get() + row * sizeof(int64_t))
		               : Load<int32_t>(data.get() + row * sizeof(int32_t));
	}
	void Set(const idx_t row, const int64_t value) {
		if (is_wide) {
			Store<int64_t>(value, data.get() + row * sizeof(int64_t));
		} else {
			Store<int32_t>(UnsafeNumericCast<int32_t>(value), data.get() + row * sizeof(int32_t));
		}
	}

private:
	AllocatedData data;
	bool is_wide = false;
};

struct IEJoinUnion {
	using SortedTable = PhysicalRangeJoin::GlobalSortedTable;
	using ChunkRange = std::pair<idx_t, idx_t>;
	using WriteIds = absl::FunctionRef<void(idx_t row, const DataChunk &rows, Vector &ids)>;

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

	static void AppendKey(ExecutionContext &context, InterruptState &interrupt, SortedTable &table,
	                      ExpressionExecutor &executor, SortedTable &marked, const ChunkRange &range,
	                      WriteIds write_ids);

	static void ExtractColumn(const SortedTable &table, idx_t col_idx, const ChunkRange &range, IEJoinColumn &column);

	static idx_t FirstUnmatched(const SortedTable &l2, const std::vector<JoinCondition> &conditions, idx_t row);
	static irs::DynamicBitset MarkRange(const SortedTable &l2, const IEJoinColumn &p,
	                                    const std::vector<JoinCondition> &conditions, const ChunkRange &range);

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

	IEJoinUnion(SortedTable &l2, const IEJoinColumn &li, const IEJoinColumn &p, irs::DynamicBitset marked,
	            const std::vector<JoinCondition> &conditions, const ChunkRange &chunks);

	static void InitializeTables(ClientContext &client, const PhysicalComparisonJoin &op,
	                             const std::vector<JoinCondition> &conditions, idx_t count,
	                             std::unique_ptr<SortedTable> &l1, std::unique_ptr<SortedTable> &l2);

	//! Start the current row.
	//! Returns false if there are no more rows to process
	bool NextRow();

	//! Finish this row and move to the next one.
	//! Returns false if there are no more rows to process
	bool FinishRow() {
		++i;
		return NextRow();
	}

	idx_t LeftRow() const {
		return UnsafeNumericCast<idx_t>(li[pos] - 1);
	}

	//! Inverted loop
	idx_t JoinBlocks(std::vector<idx_t> &lsel, std::vector<idx_t> &rsel);
	idx_t MatchedRows(std::vector<idx_t> &lsel);

	//! B
	irs::BitTree b;

	//! Iteration state
	idx_t n;
	idx_t i;
	idx_t n_j;
	idx_t j;
	const irs::RowFormat::Plan::Keys keys;
	const bool strict;
	UnionIterator op2;
	UnionIterator off2;
	idx_t pos = 0;

	//! ANTI JOIN bookmark
	idx_t anti_i;

	//! Li
	const IEJoinColumn &li;
	//! P
	const IEJoinColumn &p;
};

} // namespace duckdb
