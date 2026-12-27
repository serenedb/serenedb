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

#pragma once

#include <absl/algorithm/container.h>

#include <memory>
#include <utility>

#include "iresearch/common/common.hpp"
#include "iresearch/common/enums/filter_reorder.hpp"
#include "iresearch/common/random_engine.hpp"
#include "iresearch/common/time_point.hpp"
#include "iresearch/planner/table_filter_set.hpp"

namespace duckdb {

class Logger;

struct AdaptiveFilterState {
  TimePoint monotonic_start;
};

enum class AdaptiveFilterSource : uint8_t {
  INITIAL,
  SEEDED,
};

class AdaptiveFilter {
 public:
  AdaptiveFilter(const Expression& expr, FilterReorder reorder);
  explicit AdaptiveFilter(const TableFilterSet& table_filters,
                          std::vector<idx_t> filter_global_pos = {});
  //! An identity permutation over an externally owned filter list.
  explicit AdaptiveFilter(idx_t filter_count)
    : AdaptiveFilter(filter_count, filter_count - 1) {}
  AdaptiveFilter(idx_t filter_count, idx_t last_place);

 public:
  void AdaptRuntimeStatistics(double duration);

  bool Remap(const TableFilterSet& new_filters,
             const std::vector<idx_t>& new_ids);

  bool WasMeasured() const { return !warmup || iteration_count != 0; }

  bool OnTrial() const { return observe; }

  bool RejectedSwap() const {
    return absl::c_any_of(swap_likeliness,
                          [](idx_t likeliness) { return likeliness < 100; });
  }

  AdaptiveFilterState BeginFilter() const;
  void EndFilter(AdaptiveFilterState state);

  const std::vector<idx_t>& GetPermutation() const { return permutation; }

  void SetLogger(std::shared_ptr<Logger> logger, std::string file_path = "",
                 AdaptiveFilterSource source = AdaptiveFilterSource::INITIAL);

 private:
  std::vector<std::pair<std::string, std::string>> BuildInitInfo(
    AdaptiveFilterSource source) const;
  bool CanSwap(idx_t idx) const;

 private:
  std::vector<idx_t> permutation;
  std::vector<idx_t> swap_likeliness;
  bool disable_permutations = false;
  FilterReorder reorder = FilterReorder::ALWAYS;
  bool observe = false;
  bool warmup = false;
  std::vector<bool> can_throw;
  std::vector<idx_t> filter_global_pos;
  //! used for adaptive expression reordering
  idx_t iteration_count = 0;
  idx_t swap_idx = 0;
  idx_t right_random_border = 0;
  idx_t observe_interval = 0;
  idx_t execute_interval = 0;
  double runtime_sum = 0;
  double prev_mean = 0;
  RandomEngine generator;
  std::shared_ptr<Logger> logger;
  std::string log_file_path;
};

}  // namespace duckdb
