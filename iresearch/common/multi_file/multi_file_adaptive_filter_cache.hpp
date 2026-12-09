//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/multi_file/multi_file_adaptive_filter_cache.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/multi_file/multi_file_data.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/execution/adaptive_filter.hpp"

namespace duckdb {
class BaseFileReader;
class ClientContext;
class Logger;
class TableFilterSet;

//! Per-thread cache for learned AdaptiveFilter order.
class MultiFileAdaptiveFilterCache {
public:
	void InitializeAdaptiveFilter(const TableFilterSet &filters,
	                              const vector<MultiFileGlobalIndex> &filter_global_indices, shared_ptr<Logger> logger,
	                              const string &file_path);

	AdaptiveFilter &InitializeAdaptiveFilter(ClientContext &context, const BaseFileReader &reader);
	AdaptiveFilter &Prepare(const BaseFileReader &reader);
	void Announce(shared_ptr<Logger> logger);

	AdaptiveFilter &GetAdaptiveFilter() const;

private:
	void Prepare(const TableFilterSet &filters, const vector<MultiFileGlobalIndex> &filter_global_indices,
	             const string &file_path);

	unique_ptr<AdaptiveFilter> filter;
	vector<idx_t> identities;
	string file_path;
	AdaptiveFilterSource source = AdaptiveFilterSource::INITIAL;
};

} // namespace duckdb
