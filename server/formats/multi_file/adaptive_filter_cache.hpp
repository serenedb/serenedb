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

#pragma once

#include "iresearch/formats/column/filter/adaptive_filter.hpp"

namespace duckdb {

class BaseFileReader;
class ClientContext;

//! Per-thread cache for learned AdaptiveFilter order.
class MultiFileAdaptiveFilterCache {
 public:
  AdaptiveFilter& InitializeAdaptiveFilter(ClientContext& context,
                                           const BaseFileReader& reader);
  AdaptiveFilter& GetAdaptiveFilter() const;

 private:
  std::unique_ptr<AdaptiveFilter> filter;
  std::unique_ptr<AdaptiveFilter> previous;
  std::vector<idx_t> identities;
};

}  // namespace duckdb
