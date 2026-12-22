#include "iresearch/common/multi_file/multi_file_adaptive_filter_cache.hpp"

#include "iresearch/common/multi_file/base_file_reader.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/table_filter_set.hpp"

namespace duckdb {

AdaptiveFilter &MultiFileAdaptiveFilterCache::InitializeAdaptiveFilter(ClientContext &context,
                                                                       const BaseFileReader &reader) {
	identities.clear();
	identities.reserve(reader.filter_global_indices.size());
	for (const auto &global_index : reader.filter_global_indices) {
		identities.push_back(global_index.GetIndex());
	}
	const bool seeded = filter && filter->Remap(*reader.filters, identities);
	if (!seeded) {
		filter = std::make_unique<AdaptiveFilter>(*reader.filters, std::move(identities));
	}
	filter->SetLogger(context.logger, reader.GetFileName(),
	                  seeded ? AdaptiveFilterSource::SEEDED : AdaptiveFilterSource::INITIAL);
	return *filter;
}

AdaptiveFilter &MultiFileAdaptiveFilterCache::GetAdaptiveFilter() const {
	if (!filter) {
		throw InternalException(
		    "Filter from MultiFileAdaptiveFilterCache must be initialized by 'InitializeAdaptiveFilter' first.");
	}
	return *filter;
}

} // namespace duckdb
