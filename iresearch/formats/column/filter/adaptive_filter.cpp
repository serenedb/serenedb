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

#include "iresearch/formats/column/filter/adaptive_filter.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/strings/str_join.h>

#include <magic_enum/magic_enum.hpp>
#include <vector>

#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/runtime/log/message.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"

namespace duckdb {

LogicalType AdaptiveFilterLogType::GetLogType() {
  return LogicalType::STRUCT({
    {"event", LogicalType::VARCHAR},
    {"file_path", LogicalType::VARCHAR},
    {"permutation", LogicalType::VARCHAR},
    {"info", TextMap()},
  });
}

std::string AdaptiveFilterLogType::ConstructLogMessage(
  std::string_view event, std::string_view file_path,
  std::span<const idx_t> permutation,
  std::span<const std::pair<std::string, std::string>> info) {
  return MessageOf({
    {"event", event},
    {"file_path", file_path},
    {"permutation", absl::StrCat("[", absl::StrJoin(permutation, ", "), "]")},
    {"info", MapOf(info)},
  });
}

FilterOrder FilterOrder::AsGiven(idx_t count) {
  FilterOrder order;
  order.permutation.resize(count);
  absl::c_iota(order.permutation, 0);
  return order;
}

AdaptiveFilter::AdaptiveFilter(FilterOrder order_p)
  : order(std::move(order_p)),
    swap_likeliness(std::max<idx_t>(order.permutation.size(), 1) - 1, 100),
    right_random_border(100 * swap_likeliness.size()) {
  order.fixed |= order.reorder == FilterReorder::NEVER;
}

bool AdaptiveFilter::Remap(const std::vector<idx_t>& new_ids) {
  if (new_ids.size() != order.positions.size()) {
    // missing filter cant remap
    return false;
  }
  irs::containers::FlatHashMap<idx_t, idx_t> new_position_by_identity;
  for (idx_t i = 0; i < new_ids.size(); i++) {
    new_position_by_identity.emplace(new_ids[i], i);
  }
  std::vector<idx_t> old_to_new(order.positions.size());
  for (idx_t i = 0; i < order.positions.size(); i++) {
    auto it = new_position_by_identity.find(order.positions[i]);
    if (it == new_position_by_identity.end()) {
      return false;
    }
    old_to_new[i] = it->second;
  }
  for (auto& p : order.permutation) {
    p = old_to_new[p];
  }
  order.positions = new_ids;
  return true;
}

void AdaptiveFilter::SetLogger(std::shared_ptr<Logger> logger_p,
                               std::string file_path,
                               AdaptiveFilterSource source) {
  logger = std::move(logger_p);
  log_file_path = std::move(file_path);
  if (!logger) {
    return;
  }
  DUCKDB_LOG(logger, AdaptiveFilterLogType, "INIT", log_file_path,
             order.permutation, BuildInitInfo(source));
}

std::vector<std::pair<std::string, std::string>> AdaptiveFilter::BuildInitInfo(
  AdaptiveFilterSource source) const {
  std::vector<std::pair<std::string, std::string>> info;
  info.emplace_back("source", magic_enum::enum_name(source));
  if (!order.positions.empty()) {
    info.emplace_back(
      "columns", absl::StrCat("[",
                              absl::StrJoin(order.permutation, ", ",
                                            [&](std::string* out, idx_t p) {
                                              absl::StrAppend(
                                                out, order.positions[p]);
                                            }),
                              "]"));
  }
  return info;
}

bool AdaptiveFilter::CanSwap(idx_t idx) const {
  auto left = order.permutation[idx];
  auto right = order.permutation[idx + 1];
  constexpr idx_t kNegligible = 20;
  if (!order.costs.empty() &&
      order.costs[left] * kNegligible < order.costs[right]) {
    return false;
  }
  switch (order.reorder) {
    case FilterReorder::SAFE:
      return !order.can_throw[left] && !order.can_throw[right];
    case FilterReorder::FAST:
      return !order.can_throw[right] || right < left;
    case FilterReorder::NEVER:
      return false;
    case FilterReorder::ALWAYS:
      return true;
  }
}

AdaptiveFilterState AdaptiveFilter::BeginFilter() const {
  if (order.permutation.size() <= 1 || order.fixed) {
    return AdaptiveFilterState();
  }
  AdaptiveFilterState state;
  state.monotonic_start = TimePoint::Tick();
  return state;
}

void AdaptiveFilter::EndFilter(AdaptiveFilterState state) {
  if (order.permutation.size() <= 1 || order.fixed) {
    // nothing to permute
    return;
  }
  AdaptRuntimeStatistics(state.monotonic_start.ElapsedSeconds());
}

void AdaptiveFilter::AdaptRuntimeStatistics(double duration) {
  iteration_count++;
  runtime_sum += duration;

  D_ASSERT(!order.fixed);
  if (!warmup) {
    // Stop once the trial cannot beat the previous mean, even if its remaining
    // chunks were free.
    if (observe &&
        (iteration_count == observe_interval ||
         runtime_sum >= prev_mean * static_cast<double>(observe_interval))) {
      // keep swap if runtime decreased, else reverse swap
      auto trial_mean = runtime_sum / static_cast<double>(iteration_count);
      const char* action;
      if (prev_mean - trial_mean <= 0) {
        // reverse swap because runtime didn't decrease
        std::swap(order.permutation[swap_idx], order.permutation[swap_idx + 1]);

        // decrease swap likeliness, but make sure there is always a small
        // likeliness left
        if (swap_likeliness[swap_idx] > 1) {
          swap_likeliness[swap_idx] /= 2;
        }
        action = "reverted";
      } else {
        // keep swap because runtime decreased, reset likeliness
        swap_likeliness[swap_idx] = 100;
        action = "kept";
      }
      if (logger) {
        DUCKDB_LOG(
          logger, AdaptiveFilterLogType, "REORDER", log_file_path,
          order.permutation,
          (std::vector<std::pair<std::string, std::string>>{
            {"action", action},
            {"swap_idx", absl::StrCat(swap_idx)},
            {"prev_mean_us", absl::StrFormat("%.3f", prev_mean * 1e6)},
            {"trial_mean_us", absl::StrFormat("%.3f", trial_mean * 1e6)}}));
      }
      observe = false;

      // reset values
      iteration_count = 0;
      runtime_sum = 0.0;
    } else if (!observe && iteration_count == execute_interval) {
      // save old mean to evaluate swap
      prev_mean = runtime_sum / static_cast<double>(iteration_count);

      // get swap index and swap likeliness
      // a <= i <= b
      auto random_number = generator.NextRandomInteger(
        1, NumericCast<uint32_t>(right_random_border));

      swap_idx = random_number / 100;  // index to be swapped
      idx_t likeliness =
        random_number - 100 * swap_idx;  // random number between [0, 100)

      // check if swap is going to happen
      if (swap_likeliness[swap_idx] > likeliness && CanSwap(swap_idx)) {
        // swap
        std::swap(order.permutation[swap_idx], order.permutation[swap_idx + 1]);

        // observe whether swap will be applied
        observe = true;
      }

      // reset values
      iteration_count = 0;
      runtime_sum = 0.0;
    }
  } else {
    if (iteration_count == 5) {
      // initially set all values
      iteration_count = 0;
      runtime_sum = 0.0;
      observe = false;
      warmup = false;
    }
  }
}

}  // namespace duckdb
