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

#include <memory>

#include "iresearch/formats/column/filter/cache.hpp"
#include "iresearch/formats/column/filter/executor.hpp"
#include "iresearch/formats/column/filter/zonemap_checker.hpp"
#include "iresearch/utils/error/speculate.hpp"

namespace duckdb {

struct TableFilterState {
  explicit TableFilterState(FilterExecutor* executor = nullptr,
                            const ZonemapChecker* zonemap_checker = nullptr)
    : executor(executor), zonemap_checker(zonemap_checker) {}
  TableFilterState(const TableFilterState&) = delete;
  TableFilterState& operator=(const TableFilterState&) = delete;
  virtual ~TableFilterState();

  std::unique_ptr<TableFilterCache> CreateCache(Vector& values, idx_t count);

  bool Run(auto&& filter) const {
    if (speculative) {
      return Speculate(filter);
    }
    filter();
    return true;
  }

  FilterExecutor* executor;
  const ZonemapChecker* zonemap_checker;
  std::shared_ptr<TableFilterCacheIdentity> cache_identity;
  //! Whether evaluating the filter can throw. Such a filter must only ever be
  //! evaluated on the rows that are still selected - evaluating it on the
  //! distinct values of a segment (a dictionary, the RLE runs) would raise
  //! errors for rows that another filter already removed
  bool can_throw = false;
  //! Whether a pure cache plan is available for this filter.
  bool can_cache = false;
  bool can_cache_result = false;
  bool speculative = false;
  bool failed = false;
  bool has_failed = false;
  bool answers_known = false;
};

}  // namespace duckdb
