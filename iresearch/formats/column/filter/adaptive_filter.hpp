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
#include <utility>
#include <vector>

#include "iresearch/runtime/filter_reorder.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/random_engine.hpp"
#include "iresearch/utils/system/time_point.hpp"
#include "server/planner/filter/set.hpp"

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
  explicit AdaptiveFilter(idx_t filter_count);

 public:
  void AdaptRuntimeStatistics(double duration);

  bool Remap(const TableFilterSet& new_filters,
             const std::vector<idx_t>& new_ids);

  bool WasMeasured() const { return !warmup || iteration_count != 0; }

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
