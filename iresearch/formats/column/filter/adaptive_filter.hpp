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
#include <string>
#include <utility>
#include <vector>

#include "iresearch/runtime/filter_reorder.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/runtime/log/type.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/random_engine.hpp"
#include "iresearch/utils/system/time_point.hpp"

namespace duckdb {

struct AdaptiveFilterLogType {
  static constexpr std::string_view NAME = "AdaptiveFilter";
  static constexpr auto LEVEL = LogLevel::LOG_DEBUG;

  static LogicalType GetLogType();
  static std::string ConstructLogMessage(
    std::string_view event, std::string_view file_path,
    std::span<const idx_t> permutation,
    std::span<const std::pair<std::string, std::string>> info);
};

struct AdaptiveFilterState {
  TimePoint monotonic_start;
};

enum class AdaptiveFilterSource : uint8_t {
  INITIAL,
  SEEDED,
};

struct FilterOrder {
  static FilterOrder AsGiven(idx_t count);

  std::vector<idx_t> permutation;
  std::vector<bool> can_throw;
  std::vector<idx_t> costs;
  std::vector<idx_t> positions;
  FilterReorder reorder = FilterReorder::ALWAYS;
  bool fixed = false;
};

class AdaptiveFilter {
 public:
  explicit AdaptiveFilter(FilterOrder order);

 public:
  void AdaptRuntimeStatistics(double duration);

  bool Remap(const std::vector<idx_t>& new_ids);

  bool WasMeasured() const { return !warmup || iteration_count != 0; }

  AdaptiveFilterState BeginFilter() const;
  void EndFilter(AdaptiveFilterState state);

  const std::vector<idx_t>& GetPermutation() const { return order.permutation; }

  void SetLogger(std::shared_ptr<Logger> logger, std::string file_path = "",
                 AdaptiveFilterSource source = AdaptiveFilterSource::INITIAL);

 private:
  std::vector<std::pair<std::string, std::string>> BuildInitInfo(
    AdaptiveFilterSource source) const;
  bool CanSwap(idx_t idx) const;

 private:
  FilterOrder order;
  std::vector<idx_t> swap_likeliness;
  bool observe = false;
  bool warmup = true;
  //! used for adaptive expression reordering
  idx_t iteration_count = 0;
  idx_t swap_idx = 0;
  idx_t right_random_border = 0;
  idx_t observe_interval = 10;
  idx_t execute_interval = 20;
  double runtime_sum = 0;
  double prev_mean = 0;
  RandomEngine generator;
  std::shared_ptr<Logger> logger;
  std::string log_file_path;
};

}  // namespace duckdb
