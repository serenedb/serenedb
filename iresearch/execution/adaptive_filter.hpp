//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/adaptive_filter.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/planner/table_filter_set.hpp"
#include "iresearch/common/common.hpp"
#include "iresearch/common/enums/filter_reorder.hpp"
#include "iresearch/common/random_engine.hpp"
#include "iresearch/common/shared_ptr.hpp"
#include "iresearch/common/pair.hpp"
#include "iresearch/common/time_point.hpp"

namespace duckdb {

class Logger;

struct AdaptiveFilterState {
	TimePoint monotonic_start;
};

enum class AdaptiveFilterSource : uint8_t {
	INITIAL,
	SEEDED,
};

class AdaptiveFilter {
public:
	AdaptiveFilter(const Expression &expr, FilterReorder reorder);
	explicit AdaptiveFilter(const TableFilterSet &table_filters, vector<idx_t> filter_global_pos = {});
	//! An identity permutation over an externally owned filter list.
	explicit AdaptiveFilter(idx_t filter_count);

public:
	void AdaptRuntimeStatistics(double duration);

	bool Remap(const TableFilterSet &new_filters, vector<idx_t> new_ids);

	AdaptiveFilterState BeginFilter() const;
	void EndFilter(AdaptiveFilterState state);

	const vector<idx_t> &GetPermutation() const {
		return permutation;
	}

	void SetLogger(shared_ptr<Logger> logger, string file_path = "",
	               AdaptiveFilterSource source = AdaptiveFilterSource::INITIAL,
	               const vector<idx_t> &filter_identities = {});

private:
	vector<pair<string, string>> BuildInitInfo(AdaptiveFilterSource source,
	                                           const vector<idx_t> &filter_identities) const;
	bool CanSwap(idx_t idx) const;

private:
	vector<idx_t> permutation;
	vector<idx_t> swap_likeliness;
	bool disable_permutations = false;
	FilterReorder reorder = FilterReorder::ALWAYS;
	vector<bool> can_throw;
	vector<idx_t> filter_global_pos;
	//! used for adaptive expression reordering
	idx_t iteration_count = 0;
	idx_t swap_idx = 0;
	idx_t right_random_border = 0;
	idx_t observe_interval = 0;
	idx_t execute_interval = 0;
	double runtime_sum = 0;
	double prev_mean = 0;
	bool observe = false;
	bool warmup = false;
	RandomEngine generator;
	shared_ptr<Logger> logger;
	string log_file_path;
};
} // namespace duckdb
