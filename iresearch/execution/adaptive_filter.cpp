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

#include "iresearch/execution/adaptive_filter.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <magic_enum/magic_enum.hpp>
#include <vector>

#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/optimizer/expression_heuristics.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/expression_barrier.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/planner/table_filter.hpp"
#include "iresearch/planner/table_filter_set.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

AdaptiveFilter::AdaptiveFilter(const Expression& expr, FilterReorder reorder_p)
  : disable_permutations(reorder_p == FilterReorder::NEVER),
    reorder(reorder_p),
    warmup(true),
    observe_interval(10),
    execute_interval(20) {
  auto& conj_expr = downCast<BoundConjunctionExpression>(expr);
  D_ASSERT(conj_expr.GetChildren().size() > 1);
  for (idx_t idx = 0; idx < conj_expr.GetChildren().size(); idx++) {
    permutation.push_back(idx);
    can_throw.push_back(conj_expr.GetChildren()[idx]->CanThrow());
    if (ExpressionBarrier::Contains(*conj_expr.GetChildren()[idx])) {
      disable_permutations = true;
    }
    if (idx != conj_expr.GetChildren().size() - 1) {
      swap_likeliness.push_back(100);
    }
  }
  right_random_border = 100 * (conj_expr.GetChildren().size() - 1);
}

AdaptiveFilter::AdaptiveFilter(const TableFilterSet& table_filters,
                               std::vector<idx_t> filter_global_pos_p)
  : warmup(true), observe_interval(10), execute_interval(20) {
  permutation = ExpressionHeuristics::GetInitialOrder(table_filters);
  for (auto& entry : table_filters) {
    auto& expr_filter =
      ExpressionFilter::GetExpressionFilter(entry.Filter(), "AdaptiveFilter");
    if (expr_filter.expr->CanThrow() ||
        ExpressionBarrier::Contains(*expr_filter.expr)) {
      // a filter that can throw must keep the order the optimizer put it in
      disable_permutations = true;
    }
  }
  for (idx_t idx = 1; idx < table_filters.FilterCount(); idx++) {
    swap_likeliness.push_back(100);
  }
  filter_global_pos = std::move(filter_global_pos_p);
  right_random_border = 100 * (table_filters.FilterCount() - 1);
}

AdaptiveFilter::AdaptiveFilter(idx_t filter_count, idx_t last_place)
  : warmup(true), observe_interval(10), execute_interval(20) {
  D_ASSERT(filter_count > 1 && last_place < filter_count);
  for (idx_t idx = 0; idx < filter_count; idx++) {
    permutation.push_back(idx);
    if (idx != filter_count - 1) {
      swap_likeliness.push_back(100);
    }
  }
  std::rotate(permutation.begin() + last_place, permutation.end() - 1,
              permutation.end());
  right_random_border = 100 * (filter_count - 1);
}

bool AdaptiveFilter::Remap(const TableFilterSet& new_filters,
                           const std::vector<idx_t>& new_ids) {
  if (new_ids.size() != filter_global_pos.size() ||
      new_ids.size() != new_filters.FilterCount()) {
    // missing filter cant remap
    return false;
  }
  irs::containers::NodeHashMap<idx_t, idx_t> new_position_by_identity;
  for (idx_t i = 0; i < new_ids.size(); i++) {
    new_position_by_identity.emplace(new_ids[i], i);
  }
  std::vector<idx_t> old_to_new(filter_global_pos.size());
  for (idx_t i = 0; i < filter_global_pos.size(); i++) {
    auto it = new_position_by_identity.find(filter_global_pos[i]);
    if (it == new_position_by_identity.end()) {
      return false;
    }
    old_to_new[i] = it->second;
  }
  for (auto& p : permutation) {
    p = old_to_new[p];
  }
  filter_global_pos = new_ids;
  right_random_border = 100 * (new_filters.FilterCount() - 1);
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
  DUCKDB_LOG(logger, AdaptiveFilterLogType, "INIT", log_file_path, permutation,
             BuildInitInfo(source));
}

std::vector<std::pair<std::string, std::string>> AdaptiveFilter::BuildInitInfo(
  AdaptiveFilterSource source) const {
  std::vector<std::pair<std::string, std::string>> info;
  info.emplace_back("source", magic_enum::enum_name(source));
  if (!filter_global_pos.empty()) {
    info.emplace_back(
      "columns", absl::StrCat("[",
                              absl::StrJoin(permutation, ", ",
                                            [&](std::string* out, idx_t p) {
                                              absl::StrAppend(
                                                out, filter_global_pos[p]);
                                            }),
                              "]"));
  }
  return info;
}

bool AdaptiveFilter::CanSwap(idx_t idx) const {
  auto left = permutation[idx];
  auto right = permutation[idx + 1];
  switch (reorder) {
    case FilterReorder::SAFE:
      return !can_throw[left] && !can_throw[right];
    case FilterReorder::FAST:
      return !can_throw[right] || right < left;
    case FilterReorder::NEVER:
      return false;
    case FilterReorder::ALWAYS:
      return true;
  }
}

AdaptiveFilterState AdaptiveFilter::BeginFilter() const {
  if (permutation.size() <= 1 || disable_permutations) {
    return AdaptiveFilterState();
  }
  AdaptiveFilterState state;
  state.monotonic_start = TimePoint::Tick();
  return state;
}

void AdaptiveFilter::EndFilter(AdaptiveFilterState state) {
  if (permutation.size() <= 1 || disable_permutations) {
    // nothing to permute
    return;
  }
  AdaptRuntimeStatistics(state.monotonic_start.ElapsedSeconds());
}

void AdaptiveFilter::AdaptRuntimeStatistics(double duration) {
  iteration_count++;
  runtime_sum += duration;

  D_ASSERT(!disable_permutations);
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
        std::swap(permutation[swap_idx], permutation[swap_idx + 1]);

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
          logger, AdaptiveFilterLogType, "REORDER", log_file_path, permutation,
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
        std::swap(permutation[swap_idx], permutation[swap_idx + 1]);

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
