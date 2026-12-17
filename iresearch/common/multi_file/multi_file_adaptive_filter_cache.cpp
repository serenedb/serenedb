#include "iresearch/common/multi_file/multi_file_adaptive_filter_cache.hpp"

#include "iresearch/common/multi_file/base_file_reader.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/table_filter_set.hpp"

namespace duckdb {

void MultiFileAdaptiveFilterCache::Prepare(const TableFilterSet &filters,
                                           const std::vector<MultiFileGlobalIndex> &filter_global_indices,
                                           const std::string &file_path_p) {
	identities.clear();
	for (const auto &global_index : filter_global_indices) {
		identities.push_back(global_index.GetIndex());
	}
	file_path = file_path_p;
	source = AdaptiveFilterSource::INITIAL;
	if (filter && filter->Remap(filters, identities)) {
		source = AdaptiveFilterSource::SEEDED;
	} else {
		filter = std::make_unique<AdaptiveFilter>(filters, identities);
	}
}

void MultiFileAdaptiveFilterCache::Announce(std::shared_ptr<Logger> logger) {
	filter->SetLogger(std::move(logger), file_path, source, identities);
}

AdaptiveFilter &MultiFileAdaptiveFilterCache::Prepare(const BaseFileReader &reader) {
	Prepare(*reader.filters, reader.filter_global_indices, reader.GetFileName());
	return *filter;
}

AdaptiveFilter &MultiFileAdaptiveFilterCache::InitializeAdaptiveFilter(ClientContext &context,
                                                                       const BaseFileReader &reader) {
	Prepare(reader);
	Announce(context.logger);
	return *filter;
}

AdaptiveFilter &MultiFileAdaptiveFilterCache::GetAdaptiveFilter() const {
	if (!filter) {
		THROW_SQL_ERROR(
		    ERR_CODE(ERRCODE_INTERNAL_ERROR),
		    ERR_MSG("Filter from MultiFileAdaptiveFilterCache must be initialized by 'InitializeAdaptiveFilter' first."));
	}
	return *filter;
}

} // namespace duckdb
