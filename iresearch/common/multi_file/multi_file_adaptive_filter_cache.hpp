//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/multi_file/multi_file_adaptive_filter_cache.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/execution/adaptive_filter.hpp"

namespace duckdb {
class BaseFileReader;
class ClientContext;

//! Per-thread cache for learned AdaptiveFilter order.
class MultiFileAdaptiveFilterCache {
public:
	AdaptiveFilter &InitializeAdaptiveFilter(ClientContext &context, const BaseFileReader &reader);
	AdaptiveFilter &GetAdaptiveFilter() const;

private:
	std::unique_ptr<AdaptiveFilter> filter;
	std::unique_ptr<AdaptiveFilter> previous;
	std::vector<idx_t> identities;
};

} // namespace duckdb
