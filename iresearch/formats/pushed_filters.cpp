#include "iresearch/formats/pushed_filters.hpp"

#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/planner/table_filter_set.hpp"
#include "iresearch/storage/table/column_segment.hpp"

namespace duckdb {

void PushedFilters::Initialize(ClientContext &context, optional_ptr<const TableFilterSet> filters) {
	columns.clear();
	states.clear();
	own_order.reset();
	order = nullptr;
	filter_set = filters;
	if (!filters) {
		return;
	}
	for (auto &entry : *filters) {
		columns.push_back(entry.GetIndex().GetIndex());
		states.push_back(TableFilterState::Initialize(context, entry.Filter()));
	}
}

AdaptiveFilter &PushedFilters::Order() {
	if (order) {
		return *order;
	}
	if (!own_order) {
		own_order = make_uniq<AdaptiveFilter>(*filter_set);
	}
	return *own_order;
}

void PushedFilters::SliceLevels(DataChunk &chunk, idx_t kept) {
	SelectionVector tail;
	for (idx_t d = decoded.size(); d-- > 0;) {
		const auto &level = levels[d];
		if (level.IsSet()) {
			if (!tail.IsSet()) {
				tail.Initialize(level);
			} else {
				SelectionVector merged(STANDARD_VECTOR_SIZE);
				for (idx_t i = 0; i < kept; i++) {
					merged.set_index(i, level.get_index(tail.get_index(i)));
				}
				tail.Initialize(merged);
			}
		}
		if (tail.IsSet()) {
			chunk.data[decoded[d]].Slice(tail, kept);
		}
	}
}

} // namespace duckdb
