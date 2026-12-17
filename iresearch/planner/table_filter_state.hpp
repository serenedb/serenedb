//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/table_filter_state.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/planner/table_filter.hpp"
#include "iresearch/common/enums/filter_reorder.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include <memory>
#include <optional>

namespace duckdb {

struct SelectionVector;
class Vector;
class ZonemapChecker;
struct TableFilterState;

struct TableFilterCacheIdentity {
	bool valid = true;
};

class TableFilterCache {
public:
	virtual ~TableFilterCache() = default;

	bool IsValidFor(const TableFilterState &state) const;
	void Filter(const SelectionVector &value_indices, SelectionVector &sel, idx_t &count);
	void FilterConstant(idx_t value_index, idx_t &count);
	//! Selection indexes runs; row_counts supplies the logical row weight of each run.
	void FilterRuns(const SelectionVector &value_indices, array_ptr<const idx_t> row_counts, SelectionVector &sel,
	                idx_t &count);
	bool CanSkipAll() const;
	//! Whether this batch can be filtered without reading value indices. Does not advance adaptive feedback.
	bool CanAcceptAll() const;
	//! Borrow a pure root mask while the cache and its filter state remain alive.
	std::optional<array_ptr<const bool>> GetPureMask() const;

protected:
	virtual std::optional<array_ptr<const bool>> GetPureMaskInternal() const {
		return {};
	}
	virtual bool CanAcceptAllInternal() const {
		return false;
	}
	virtual bool CanSkipAllInternal() const {
		return false;
	}
	virtual void FilterInternal(const SelectionVector &value_indices, SelectionVector &sel, idx_t &count) = 0;
	virtual void FilterConstantInternal(idx_t value_index, idx_t &count) = 0;
	virtual void FilterRunsInternal(const SelectionVector &value_indices, array_ptr<const idx_t> row_counts,
	                                SelectionVector &sel, idx_t &count) = 0;

private:
	friend struct TableFilterState;
	std::shared_ptr<TableFilterCacheIdentity> identity;
};

struct ExpressionFilterExecutor {
	virtual ~ExpressionFilterExecutor() = default;

	static std::unique_ptr<ExpressionFilterExecutor> TryCreate(const Expression &expression, FilterReorder reorder);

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
	virtual bool CanCache() const {
		return false;
	}
	virtual std::unique_ptr<TableFilterCache> CreateCache(Vector &values, idx_t count);
};

//! Thread-local state for executing a table filter
struct TableFilterState {
public:
	TableFilterState() = default;
	TableFilterState(const TableFilterState &) = delete;
	TableFilterState &operator=(const TableFilterState &) = delete;
	virtual ~TableFilterState();

public:
	static std::unique_ptr<TableFilterState> Initialize(ClientContext &context, const TableFilter &filter);
	std::unique_ptr<TableFilterCache> CreateCache(Vector &values, idx_t count);

	//! Whether evaluating the filter can throw. Such a filter must only ever be evaluated on the rows that are still
	//! selected - evaluating it on the distinct values of a segment (a dictionary, the RLE runs) would raise errors
	//! for rows that another filter already removed
	bool can_throw = false;
	//! Whether a pure cache plan is available for this filter.
	bool can_cache = false;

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

private:
	friend class TableFilterCache;
	std::shared_ptr<TableFilterCacheIdentity> cache_identity;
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
	bool can_cache_result = false;
};

} // namespace duckdb
