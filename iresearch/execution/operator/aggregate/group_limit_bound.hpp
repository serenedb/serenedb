//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/aggregate/group_limit_bound.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/mutex.hpp"
#include "iresearch/common/sorting/sort_key_boundary.hpp"
#include "iresearch/execution/aggregate_hashtable.hpp"
#include "iresearch/planner/group_limit.hpp"

namespace duckdb {

class GroupBoundKeys {
public:
	virtual ~GroupBoundKeys() = default;

	virtual bool Add(DataChunk &groups, const vector<OrderModifiers> &order) = 0;
	virtual string_t LimitKey() = 0;
	virtual void AppendKeys(string &bytes, vector<idx_t> &ends) = 0;
	virtual void MayRepeat() = 0;
};

class AdmittedGroups {
public:
	idx_t Add(GroupedAggregateHashTable &table, DataChunk &groups, DataChunk &payload,
	          const unsafe_vector<idx_t> &filter, const SelectionVector &sel, idx_t admitted);

private:
	DataChunk admitted_groups;
	DataChunk admitted_payload;
};

class GroupLimitBound {
public:
	GroupLimitBound(const vector<LogicalType> &group_types, const GroupLimit &group_limit);

	static unique_ptr<GroupLimitBound> TryCreate(const vector<LogicalType> &group_types, const GroupLimit &group_limit);

	bool Ordered() const {
		return ordered;
	}
	idx_t Limit() const {
		return limit;
	}
	idx_t SortKeyWidth() const {
		return key_width;
	}
	const vector<column_t> &Columns() const {
		return columns;
	}
	const vector<LogicalType> &Types() const {
		return types;
	}
	const vector<OrderModifiers> &Order() const {
		return order;
	}
	const SortKeyBoundary &Boundary() const {
		return boundary;
	}

	unique_ptr<GroupBoundKeys> CreateKeys(Allocator &allocator) const;
	void Publish(GroupBoundKeys &keys);
	void PublishKey(string_t key) {
		D_ASSERT(ordered);
		boundary.Update(key);
	}
	bool Freeze(vector<string_t> &keys);
	void Reset();

private:
	vector<column_t> columns;
	vector<LogicalType> types;
	vector<OrderModifiers> order;
	idx_t limit;
	bool ordered;
	idx_t key_width;
	SortKeyBoundary boundary;
	annotated_mutex lock;
	string key_bytes DUCKDB_GUARDED_BY(lock);
	vector<idx_t> key_ends DUCKDB_GUARDED_BY(lock);
	bool frozen DUCKDB_GUARDED_BY(lock) = false;
};

class GroupLimitBoundFilter {
public:
	GroupLimitBoundFilter(Allocator &allocator, const GroupLimitBound &bound);

	idx_t Admit(const GroupLimitBound &bound, DataChunk &groups, SelectionVector &sel);
	idx_t SelectBefore(DataChunk &ordered_groups, SelectionVector &sel);
	bool Filtered() const {
		return filtered;
	}

private:
	SortKeyBoundaryFilter filter;
	DataChunk ordered;
	bool filtered = false;
};

class GroupLimitBoundSink {
public:
	GroupLimitBoundSink(Allocator &allocator, const GroupLimitBound &bound);

	idx_t Admit(const GroupLimitBound &bound, DataChunk &groups, SelectionVector &sel) {
		return admission.Admit(bound, groups, sel);
	}
	void AddNewGroups(GroupLimitBound &bound, GroupedAggregateHashTable &ht, idx_t new_groups,
	                  const vector<LogicalType> &group_types);

private:
	void Add(GroupLimitBound &bound, DataChunk &groups);

	GroupLimitBoundFilter admission;
	DataChunk ordered;
	SelectionVector candidate_sel;
	DataChunk candidate_groups;
	DataChunk new_group_chunk;
	unique_ptr<GroupBoundKeys> keys;
	idx_t table_groups = 0;
};

} // namespace duckdb
