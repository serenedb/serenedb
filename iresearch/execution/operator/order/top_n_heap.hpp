//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/order/top_n_heap.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/sorting/sort_key.hpp"
#include "iresearch/common/sorting/sort_key_boundary.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/planner/bound_result_modifier.hpp"

namespace duckdb {

struct TopNScanState {
	TopNScanState() : pos(0), sel(STANDARD_VECTOR_SIZE) {
	}

	idx_t pos;
	vector<sel_t> scan_order;
	SelectionVector sel;
};

class TopNHeap {
public:
	TopNHeap(ClientContext &context, const vector<LogicalType> &payload_types, const vector<BoundOrderByNode> &orders,
	         const vector<idx_t> &projections, idx_t limit, idx_t offset);
	virtual ~TopNHeap() = default;

	Allocator &allocator;
	const vector<LogicalType> &payload_types;
	const vector<BoundOrderByNode> &orders;
	const vector<idx_t> &projections;
	vector<OrderModifiers> modifiers;
	idx_t limit;
	idx_t offset;
	idx_t heap_size;
	ExpressionExecutor executor;
	DataChunk sort_chunk;
	DataChunk heap_data;
	DataChunk sort_keys;

	SelectionVector matching_sel;

	unique_ptr<SortKeyBoundaryFilter> boundary_filter;
	SelectionVector boundary_sel;
	//! This heap's slot among the shared boundary's producers, and the size at which it next reports there
	idx_t producer = DConstants::INVALID_INDEX;
	idx_t next_contribution;

public:
	void Sink(DataChunk &input, optional_ptr<SortKeyBoundary> boundary = nullptr);
	virtual void Combine(TopNHeap &other) = 0;
	virtual void Reduce() = 0;
	virtual void Finalize() = 0;
	virtual idx_t Count() const = 0;

	virtual void InitializeScan(TopNScanState &state, bool exclude_offset) = 0;
	void Scan(TopNScanState &state, DataChunk &chunk, idx_t &pos);

	bool CheckBoundaryValues(DataChunk &sort_chunk, DataChunk &payload, const SortKeyBoundary &boundary);

	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}

public:
	idx_t ReduceThreshold() const {
		return MaxValue<idx_t>(STANDARD_VECTOR_SIZE * 5ULL, 2ULL * heap_size);
	}

	idx_t InitialHeapAllocSize() const {
		return MinValue<idx_t>(STANDARD_VECTOR_SIZE * 100ULL, heap_size) + STANDARD_VECTOR_SIZE;
	}

protected:
	virtual void AddRows(DataChunk &input) = 0;
	virtual void PublishBoundary(SortKeyBoundary &boundary) = 0;
};

unique_ptr<TopNHeap> CreateTopNHeap(ClientContext &context, SortKeyType sort_key_type,
                                    const vector<LogicalType> &payload_types, const vector<BoundOrderByNode> &orders,
                                    const vector<idx_t> &projections, idx_t limit, idx_t offset);

} // namespace duckdb
