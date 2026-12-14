//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/table_filter_state.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/planner/table_filter.hpp"
#include "iresearch/execution/expression_executor.hpp"

namespace duckdb {

struct SelectionVector;
class Vector;
class ZonemapChecker;

struct ExpressionFilterExecutor {
	virtual ~ExpressionFilterExecutor() = default;

	virtual idx_t FilterSelection(SelectionVector &sel, Vector &vector, idx_t scan_count,
	                              idx_t &approved_tuple_count) = 0;
	virtual bool FiltersMasks() const {
		return false;
	}
	virtual void FilterMask(Vector &vector, idx_t count, uint64_t *mask);

	virtual bool FiltersValues() const {
		return false;
	}
	virtual bool FilterValue(const_data_ptr_t value, bool valid);
};

//! Thread-local state for executing a table filter
struct TableFilterState {
public:
	virtual ~TableFilterState() = default;

public:
	static std::unique_ptr<TableFilterState> Initialize(ClientContext &context, const TableFilter &filter);

	//! Whether evaluating the filter can throw. Such a filter must only ever be evaluated on the rows that are still
	//! selected - evaluating it on the distinct values of a segment (a dictionary, the RLE runs) would raise errors
	//! for rows that another filter already removed
	bool can_throw = false;

public:
	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}
};

struct ExpressionFilterState : public TableFilterState {
public:
	ExpressionFilterState(ClientContext &context, const Expression &expression);
	~ExpressionFilterState() override;

	ClientContext &GetContext() {
		D_ASSERT(executor);
		return executor->GetContext();
	}

	std::unique_ptr<ExpressionExecutor> executor;
	std::unique_ptr<ExpressionFilterExecutor> fast_executor;
	//! The expression's statistics check compiled once with the state: every scan-time
	//! CheckStatistics probe routes through it instead of re-walking the expression
	std::unique_ptr<ZonemapChecker> zonemap_checker;
	//! Scratch selections reused across FilterSelection calls: the result is
	//! repointed into the caller's selection, which is always consumed before
	//! this filter runs again.
	buffer_ptr<SelectionData> result_scratch;
	buffer_ptr<SelectionData> chunk_scratch;
};

} // namespace duckdb
