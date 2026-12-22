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
#include "iresearch/formats/column/filter_selection.hpp"
#include <memory>
#include <vector>

namespace duckdb {

struct DynamicFilterData;
struct ExpressionFilterState;

struct TableFilterCacheIdentity {
	bool valid = true;
};

class TableFilterCache {
public:
	virtual ~TableFilterCache() = default;

	void BindTo(std::shared_ptr<const TableFilterCacheIdentity> identity_p) {
		identity = std::move(identity_p);
	}
	bool IsValidFor(const ExpressionFilterState &state) const;
	bool CanSkipAll() const {
		return (!identity || identity->valid) && MatchesNothing();
	}
	//! Whether this batch can be filtered without reading value indices. Does not advance adaptive feedback.
	virtual bool CanAcceptAll() const = 0;
	virtual void Filter(const SelectionVector &value_indices, SelectionVector &sel, idx_t &count) = 0;

private:
	virtual bool MatchesNothing() const {
		return false;
	}

	std::shared_ptr<const TableFilterCacheIdentity> identity;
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

struct ExpressionFilterState final : public TableFilterState {
public:
	ExpressionFilterState(ClientContext &context, const Expression &expression);
	~ExpressionFilterState() override;

	idx_t FilterSelection(SelectionVector &sel, Vector &vector, idx_t scan_count, idx_t &approved_tuple_count) final;
	bool ResolveEntries(uint32_t entries, bool sorted, irs::EntryBound bound, irs::EntryRanges &ranges) const final;
	uint64_t Version() const final;

	std::unique_ptr<TableFilterCache> CreateCache(Vector &values, idx_t count);

	ClientContext &GetContext() {
		D_ASSERT(executor);
		return executor->GetContext();
	}

	const Expression &expression;
	std::vector<std::shared_ptr<DynamicFilterData>> dynamic_filters;
	std::unique_ptr<ExpressionExecutor> executor;
	std::unique_ptr<ExpressionFilterExecutor> fast_executor;
	//! Scratch selections reused across FilterSelection calls: the result is
	//! repointed into the caller's selection, which is always consumed before
	//! this filter runs again.
	buffer_ptr<SelectionData> result_scratch;
	buffer_ptr<SelectionData> chunk_scratch;
	std::shared_ptr<TableFilterCacheIdentity> cache_identity;
	//! Whether a pure cache plan is available for this filter.
	bool can_cache = false;
	bool can_cache_result = false;
};

} // namespace duckdb
