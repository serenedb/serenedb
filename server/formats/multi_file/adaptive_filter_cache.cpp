////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/formats/multi_file/adaptive_filter_cache.hpp"

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/execution/expression/filter_order.hpp"
#include "server/formats/multi_file/base_file_reader.hpp"
#include "server/planner/filter/set.hpp"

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
  if (!filter || identities.size() != reader.filters->FilterCount() ||
      !filter->Remap(identities)) {
    previous = std::move(filter);
    filter =
      std::make_unique<AdaptiveFilter>(OrderOf(*reader.filters, identities));
  }
  filter->SetLogger(context.logger, reader.GetFileName(),
                    filter->WasMeasured() ? AdaptiveFilterSource::SEEDED
                                          : AdaptiveFilterSource::INITIAL);
  return *filter;
}

AdaptiveFilter& MultiFileAdaptiveFilterCache::GetAdaptiveFilter() const {
  if (!filter) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Filter from MultiFileAdaptiveFilterCache must be initialized by "
              "'InitializeAdaptiveFilter' first."));
  }
  return *filter;
}

}  // namespace duckdb
