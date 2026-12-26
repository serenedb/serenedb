////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/common/multi_file/multi_file_adaptive_filter_cache.hpp"

#include "iresearch/common/multi_file/base_file_reader.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/table_filter_set.hpp"

namespace duckdb {

AdaptiveFilter& MultiFileAdaptiveFilterCache::InitializeAdaptiveFilter(
  ClientContext& context, const BaseFileReader& reader) {
  identities.clear();
  identities.reserve(reader.filter_global_indices.size());
  for (const auto& global_index : reader.filter_global_indices) {
    identities.push_back(global_index.GetIndex());
  }
  if (previous && !filter->WasMeasured()) {
    filter = std::move(previous);
  }
  if (!filter || !filter->Remap(*reader.filters, identities)) {
    previous = std::move(filter);
    filter = std::make_unique<AdaptiveFilter>(*reader.filters, identities);
  }
  filter->SetLogger(context.logger, reader.GetFileName(),
                    filter->WasMeasured() ? AdaptiveFilterSource::SEEDED
                                          : AdaptiveFilterSource::INITIAL);
  return *filter;
}

AdaptiveFilter& MultiFileAdaptiveFilterCache::GetAdaptiveFilter() const {
  if (!filter) {
    throw InternalException(
      "Filter from MultiFileAdaptiveFilterCache must be initialized by "
      "'InitializeAdaptiveFilter' first.");
  }
  return *filter;
}

}  // namespace duckdb
