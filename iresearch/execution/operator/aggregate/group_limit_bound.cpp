#include "iresearch/execution/operator/aggregate/group_limit_bound.hpp"

#include "iresearch/execution/operator/aggregate/group_sort_keys.hpp"

namespace duckdb {

namespace {

template <typename CODEC>
class BufferedGroupBoundKeys final : public GroupBoundKeys {
public:
	BufferedGroupBoundKeys(Allocator &allocator, const GroupLimitBound &bound)
	    : buffer(allocator, bound.SortKeyWidth(), bound.Limit()) {
	}

	bool Add(DataChunk &groups, const std::vector<OrderModifiers> &order) final {
		return buffer.Add(buffer.Encode(groups, order), groups.size());
	}

	string_t LimitKey() final {
		return buffer.LimitBytes();
	}

	void AppendKeys(std::string &bytes, std::vector<idx_t> &ends) final {
		for (idx_t i = 0; i < buffer.Limit(); i++) {
			const auto key = buffer.Bytes(buffer.Keys()[i]);
			bytes.append(key.GetData(), key.GetSize());
			ends.push_back(bytes.size());
		}
	}

	void MayRepeat() final {
		buffer.MayRepeat();
	}

private:
	GroupSortKeyBuffer<CODEC> buffer;
};

} // namespace

GroupLimitBound::GroupLimitBound(const std::vector<LogicalType> &group_types, const GroupLimit &group_limit,
                                 bool unique_keys)
    : columns(unique_keys ? group_limit.KeyColumns(group_types.size()) : group_limit.columns),
      order(group_limit.KeyOrder(columns.size())), limit(group_limit.limit.GetIndex()),
      boundary(group_types[columns[0]], order[0], group_limit.filter), ordered(!group_limit.columns.empty()) {
	for (auto column : columns) {
		types.push_back(group_types[column]);
	}
	key_width = ConstantSortKeyWidth(types);
}

std::unique_ptr<GroupBoundKeys> GroupLimitBound::CreateKeys(Allocator &allocator) const {
	return CreateForSortKeyWidth<BufferedGroupBoundKeys, GroupBoundKeys, SortKeyType::NO_PAYLOAD_FIXED_8,
	                             SortKeyType::NO_PAYLOAD_FIXED_16, SortKeyType::NO_PAYLOAD_FIXED_24,
	                             SortKeyType::NO_PAYLOAD_FIXED_32>(key_width, allocator, *this);
}

idx_t AdmittedGroups::Add(GroupedAggregateHashTable &table, DataChunk &groups, DataChunk &payload,
                          const std::vector<idx_t> &filter, const SelectionVector &sel, idx_t admitted) {
	if (admitted == groups.size()) {
		return table.AddChunk(groups, payload, filter);
	}
	if (admitted_groups.ColumnCount() == 0) {
		admitted_groups.InitializeEmpty(groups.GetTypes());
		admitted_payload.InitializeEmpty(payload.GetTypes());
	}
	admitted_groups.Slice(groups, sel, admitted);
	admitted_payload.Slice(payload, sel, admitted);
	return table.AddChunk(admitted_groups, admitted_payload, filter);
}

std::unique_ptr<GroupLimitBound> GroupLimitBound::TryCreate(const std::vector<LogicalType> &group_types,
                                                       const GroupLimit &group_limit) {
	if (!group_limit.limit.IsValid() || group_limit.limit.GetIndex() == 0 || group_types.empty() ||
	    (!group_limit.filter && group_limit.columns.empty())) {
		return nullptr;
	}
	if (!group_limit.RanksByAggregate(group_types.size())) {
		return std::make_unique<GroupLimitBound>(group_types, group_limit, true);
	}
	GroupLimit prefix;
	prefix.limit = group_limit.limit;
	prefix.filter = group_limit.filter;
	for (idx_t i = 0; i < group_limit.columns.size() && group_limit.columns[i] < group_types.size(); i++) {
		prefix.columns.push_back(group_limit.columns[i]);
		prefix.order.push_back(group_limit.order[i]);
	}
	if (!prefix.filter || prefix.columns.empty()) {
		return nullptr;
	}
	return std::make_unique<GroupLimitBound>(group_types, prefix, false);
}

void GroupLimitBound::Publish(GroupBoundKeys &keys) {
	if (ordered) {
		PublishKey(keys.LimitKey());
		return;
	}
	const absl::MutexLock guard {lock};
	if (frozen || !boundary.Update(keys.LimitKey())) {
		return;
	}
	key_bytes.clear();
	key_ends.clear();
	keys.AppendKeys(key_bytes, key_ends);
}

bool GroupLimitBound::Freeze(std::vector<string_t> &result) {
	const absl::MutexLock guard {lock};
	if (frozen) {
		return false;
	}
	frozen = true;
	result.clear();
	idx_t begin = 0;
	for (const auto end : key_ends) {
		result.emplace_back(key_bytes.data() + begin, UnsafeNumericCast<uint32_t>(end - begin));
		begin = end;
	}
	return true;
}

void GroupLimitBound::Reset() {
	boundary.Reset();
	const absl::MutexLock guard {lock};
	key_bytes.clear();
	key_ends.clear();
	frozen = false;
}

GroupLimitBoundFilter::GroupLimitBoundFilter(Allocator &allocator, const GroupLimitBound &bound)
    : filter(allocator, bound.Types(), bound.Order()) {
	ordered.InitializeEmpty(bound.Types());
}

idx_t GroupLimitBoundFilter::Admit(const GroupLimitBound &bound, DataChunk &groups, SelectionVector &sel) {
	filtered = filter.Refresh(bound.Boundary());
	if (!filtered) {
		return groups.size();
	}
	ordered.ReferenceColumns(groups, bound.Columns());
	return filter.Admit(ordered, sel);
}

idx_t GroupLimitBoundFilter::SelectBefore(DataChunk &ordered_groups, SelectionVector &sel) {
	D_ASSERT(filtered);
	idx_t before;
	filter.Select(ordered_groups, false, sel, before);
	return before;
}

GroupLimitBoundSink::GroupLimitBoundSink(Allocator &allocator, const GroupLimitBound &bound)
    : admission(allocator, bound), candidate_sel(STANDARD_VECTOR_SIZE), keys(bound.CreateKeys(allocator)) {
	ordered.InitializeEmpty(bound.Types());
	candidate_groups.InitializeEmpty(bound.Types());
}

void GroupLimitBoundSink::AddNewGroups(GroupLimitBound &bound, GroupedAggregateHashTable &ht, idx_t new_groups,
                                       const std::vector<LogicalType> &group_types, bool abandoned) {
	if (created_groups >= bound.Limit()) {
		if (ht.Count() < table_groups + new_groups) {
			keys->MayRepeat();
		}
		table_groups = ht.Count();
		if (new_group_chunk.ColumnCount() == 0) {
			new_group_chunk.InitializeEmpty(group_types);
		}
		ht.SliceNewGroups(new_group_chunk, new_groups);
		Add(bound, new_group_chunk);
		return;
	}
	created_groups += new_groups;
	if (created_groups < bound.Limit()) {
		return;
	}
	if (abandoned) {
		keys->MayRepeat();
	}
	AggregateHTScanState scan_state;
	ht.InitializeScan(scan_state);
	DataChunk groups;
	groups.Initialize(Allocator::DefaultAllocator(), group_types);
	while (ht.ScanGroups(scan_state, groups)) {
		if (groups.size() != 0) {
			Add(bound, groups);
		}
	}
	table_groups = ht.Count();
}

void GroupLimitBoundSink::Add(GroupLimitBound &bound, DataChunk &groups) {
	ordered.ReferenceColumns(groups, bound.Columns());
	if (admission.Filtered()) {
		const auto before = admission.SelectBefore(ordered, candidate_sel);
		if (before == 0) {
			return;
		}
		candidate_groups.Slice(ordered, candidate_sel, before);
	} else {
		candidate_groups.Reference(ordered);
	}
	if (keys->Add(candidate_groups, bound.Order())) {
		bound.Publish(*keys);
	}
}

} // namespace duckdb
