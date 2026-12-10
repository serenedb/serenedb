#include "iresearch/execution/operator/aggregate/group_limit_bound.hpp"

#include "iresearch/execution/operator/aggregate/group_sort_keys.hpp"

namespace duckdb {

namespace {

idx_t KeyWidth(const vector<LogicalType> &types) {
	idx_t width = 0;
	for (auto &type : types) {
		const auto physical = type.InternalType();
		if (!TypeIsConstantSize(physical)) {
			return DConstants::INVALID_INDEX;
		}
		width += 1 + GetTypeIdSize(physical);
	}
	return width;
}

template <typename CODEC>
class BufferedGroupBoundKeys final : public GroupBoundKeys {
public:
	BufferedGroupBoundKeys(Allocator &allocator, idx_t width, idx_t limit) : buffer(allocator, width, limit) {
	}

	bool Add(DataChunk &groups, const vector<OrderModifiers> &order) final {
		return buffer.Add(buffer.Encode(groups, order), groups.size());
	}

	string_t LimitKey() final {
		return buffer.LimitBytes();
	}

	void AppendKeys(string &bytes, vector<idx_t> &ends) final {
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

GroupLimitBound::GroupLimitBound(const vector<LogicalType> &group_types, const GroupLimit &group_limit)
    : columns(GroupLimitColumns(group_types.size(), group_limit)), order(GroupLimitOrder(columns.size(), group_limit)),
      limit(group_limit.limit.GetIndex()), ordered(!group_limit.columns.empty()),
      boundary(group_types[columns[0]], order[0], group_limit.filter) {
	for (auto column : columns) {
		types.push_back(group_types[column]);
	}
	key_width = KeyWidth(types);
}

unique_ptr<GroupBoundKeys> GroupLimitBound::CreateKeys(Allocator &allocator) const {
	return CreateForSortKeyWidth<BufferedGroupBoundKeys, GroupBoundKeys, SortKeyType::NO_PAYLOAD_FIXED_8,
	                             SortKeyType::NO_PAYLOAD_FIXED_16, SortKeyType::NO_PAYLOAD_FIXED_24,
	                             SortKeyType::NO_PAYLOAD_FIXED_32>(key_width, allocator, key_width, limit);
}

idx_t AdmittedGroups::Add(GroupedAggregateHashTable &table, DataChunk &groups, DataChunk &payload,
                          const unsafe_vector<idx_t> &filter, const SelectionVector &sel, idx_t admitted) {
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

unique_ptr<GroupLimitBound> GroupLimitBound::TryCreate(const vector<LogicalType> &group_types,
                                                       const GroupLimit &group_limit) {
	if (!group_limit.limit.IsValid() || group_limit.limit.GetIndex() == 0 || group_types.empty() ||
	    (!group_limit.filter && group_limit.columns.empty())) {
		return nullptr;
	}
	return make_uniq<GroupLimitBound>(group_types, group_limit);
}

void GroupLimitBound::Publish(GroupBoundKeys &keys) {
	if (ordered) {
		PublishKey(keys.LimitKey());
		return;
	}
	const annotated_lock_guard<annotated_mutex> guard {lock};
	if (frozen || !boundary.Update(keys.LimitKey())) {
		return;
	}
	key_bytes.clear();
	key_ends.clear();
	keys.AppendKeys(key_bytes, key_ends);
}

bool GroupLimitBound::Freeze(vector<string_t> &result) {
	const annotated_lock_guard<annotated_mutex> guard {lock};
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
	const annotated_lock_guard<annotated_mutex> guard {lock};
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
                                       const vector<LogicalType> &group_types) {
	if (ht.Count() < table_groups + new_groups) {
		keys->MayRepeat();
	}
	table_groups = ht.Count();
	if (new_group_chunk.ColumnCount() == 0) {
		new_group_chunk.InitializeEmpty(group_types);
	}
	ht.SliceNewGroups(new_group_chunk, new_groups);
	Add(bound, new_group_chunk);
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
