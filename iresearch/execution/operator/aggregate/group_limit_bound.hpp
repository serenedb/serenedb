//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/aggregate/group_limit_bound.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <absl/synchronization/mutex.h>
#include "iresearch/common/sorting/sort_key_boundary.hpp"
#include "iresearch/common/types/string_heap.hpp"
#include "iresearch/common/types/vector_cache.hpp"
#include "iresearch/execution/aggregate_hashtable.hpp"
#include "iresearch/planner/group_limit.hpp"

namespace duckdb {

class GroupBoundKeys {
public:
	virtual ~GroupBoundKeys() = default;

	virtual bool Add(DataChunk &groups, const std::vector<OrderModifiers> &order) = 0;
	virtual string_t LimitKey() = 0;
	virtual void AppendKeys(std::string &bytes, std::vector<idx_t> &ends) = 0;

	void MayRepeat() {
		may_repeat = true;
	}

protected:
	explicit GroupBoundKeys(idx_t limit_p) : limit(limit_p), next_compaction(limit_p) {
	}

	const idx_t limit;
	bool full = false;
	bool may_repeat = false;
	idx_t next_compaction;
};

class GroupLimitBound {
public:
	GroupLimitBound(const std::vector<LogicalType> &group_types, const GroupLimit &group_limit);

	static std::unique_ptr<GroupLimitBound> TryCreate(const std::vector<LogicalType> &group_types, const GroupLimit &group_limit);

	bool Ordered() const {
		return ordered;
	}
	idx_t Limit() const {
		return limit;
	}
	const std::vector<column_t> &Columns() const {
		return columns;
	}
	const std::vector<LogicalType> &Types() const {
		return types;
	}
	const std::vector<OrderModifiers> &Order() const {
		return order;
	}
	const SortKeyBoundary &Boundary() const {
		return boundary;
	}

	std::unique_ptr<GroupBoundKeys> CreateKeys(irs::TrackedAllocator<> allocator) const;
	void Publish(GroupBoundKeys &keys);
	bool Freeze(std::vector<string_t> &keys);
	void Reset();

private:
	std::vector<column_t> columns;
	std::vector<LogicalType> types;
	std::vector<OrderModifiers> order;
	idx_t limit;
	idx_t key_width;
	SortKeyBoundary boundary;
	absl::Mutex lock;
	std::string key_bytes ABSL_GUARDED_BY(lock);
	std::vector<idx_t> key_ends ABSL_GUARDED_BY(lock);
	bool frozen ABSL_GUARDED_BY(lock) = false;
	bool ordered;
};

class GroupLimitBoundSink {
public:
	GroupLimitBoundSink(irs::TrackedAllocator<> allocator, const GroupLimitBound &bound);

	idx_t Select(GroupLimitBound &bound, DataChunk &groups, SelectionVector &sel);
	void AddNewGroups(GroupLimitBound &bound, GroupedAggregateHashTable &ht, idx_t new_groups,
	                  const std::vector<LogicalType> &group_types, bool abandoned);

private:
	void Add(GroupLimitBound &bound, DataChunk &groups);

	SortKeyBoundaryFilter filter;
	DataChunk ordered;
	bool filtered = false;
	SelectionVector candidate_sel;
	DataChunk candidate_groups;
	DataChunk new_group_chunk;
	std::unique_ptr<GroupBoundKeys> keys;
	idx_t table_groups = 0;
	idx_t created_groups = 0;
};

class GroupLimitBoundSource {
public:
	GroupLimitBoundSource(irs::TrackedAllocator<> allocator, const GroupLimitBound &bound);

	optional_idx Select(const GroupLimitBound &bound, DataChunk &groups, SelectionVector &sel);

private:
	SortKeyBoundaryFilter filter;
	DataChunk ordered;
};

} // namespace duckdb
