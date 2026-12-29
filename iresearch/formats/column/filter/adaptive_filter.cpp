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

FilterOrder FilterOrder::AsGiven(idx_t count, std::optional<idx_t> price) {
  FilterOrder order;
  order.permutation.resize(count);
  absl::c_iota(order.permutation, 0);
  order.prices.resize(count, price);
  return order;
}

AdaptiveFilter::AdaptiveFilter(FilterOrder order_p, int64_t (*preemptions_p)())
  : order(std::move(order_p)), preemptions(preemptions_p) {
  order.prices.resize(order.permutation.size());
  order.fixed |=
    order.permutation.size() <= 1 || order.reorder == FilterReorder::NEVER;
  timed = !order.fixed && absl::c_linear_search(order.prices, std::nullopt);
  Begin(Phase::LOOK);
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
  const auto rename = [&](std::vector<idx_t>& permutation) {
    for (auto& p : permutation) {
      p = old_to_new[p];
    }
  };
  const auto move = [&](auto& of_filters) {
    auto moved = of_filters;
    for (idx_t i = 0; i < of_filters.size(); i++) {
      moved[old_to_new[i]] = of_filters[i];
    }
    of_filters = std::move(moved);
  };
  rename(order.permutation);
  rename(settled_order);
  move(order.prices);
  move(current.efforts);
  move(settled.efforts);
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

void AdaptiveFilter::Count(idx_t place, const Effort& effort) {
  auto& sum = current.efforts[order.permutation[place]];
  sum.ticks += effort.ticks;
  sum.rows += effort.rows;
  sum.dropped += effort.dropped;
  sum.fetched += effort.fetched;
  current.all.ticks += effort.ticks;
  current.all.rows += place == 0 ? effort.rows : 0;
  current.all.fetched += effort.fetched;
}

void AdaptiveFilter::Begin(Phase next, idx_t windows) {
  phase = next;
  windows_left = windows;
  current.efforts.assign(order.permutation.size(), {});
  current.all = {};
  if (timed && next != Phase::REST) {
    preemptions_before = preemptions();
  }
}

void AdaptiveFilter::LookAtNewData() {
  if (phase == Phase::REST) {
    rest_left = windows_left - std::min(windows_left, WINDOWS_PER_LOOK);
    Begin(Phase::LOOK);
  }
}

bool AdaptiveFilter::EndPhase() {
  if (timed && !by_cpu_time && phase != Phase::REST &&
      (current.all.fetched != 0 || preemptions() != preemptions_before)) {
    by_cpu_time = true;
    if (phase == Phase::TRY) {
      order.permutation = settled_order;
    }
    Begin(Phase::LOOK);
    return false;
  }
  fetched += current.all.fetched;
  if (fetched != 0) {
    wait_per_byte = static_cast<double>(waited) / static_cast<double>(fetched);
  }
  switch (phase) {
    case Phase::LOOK:
      return EndLook();
    case Phase::TRY:
      return EndTry();
    case Phase::REST:
      Begin(Phase::LOOK);
      return false;
  }
}

bool AdaptiveFilter::EndLook() {
  std::swap(settled, current);
  settled_order = order.permutation;
  const bool moved = MoveCheaperForward();
  if (!timed) {
    if (moved) {
      LogReorder("kept", {});
    }
    Rest();
    return moved;
  }
  needed = moved ? 1 : WITHOUT_EVIDENCE;
  if (moved || (rest_left == 0 && MoveNextToFront())) {
    Begin(Phase::TRY);
  } else {
    Rest();
  }
  return false;
}

bool AdaptiveFilter::EndTry() {
  const bool kept = WasFaster();
  const auto tried_order = order.permutation;
  if (!kept) {
    order.permutation = settled_order;
  }
  if (logger) {
    const auto microseconds = [](const Look& look) {
      return absl::StrFormat(
        "%.3f", static_cast<double>(TimePoint::ToNanos(look.all.ticks)) / 1e3);
    };
    LogReorder(
      kept ? "kept" : "reverted",
      {{"tried", absl::StrCat("[", absl::StrJoin(tried_order, ", "), "]")},
       {"rows", absl::StrCat(settled.all.rows)},
       {"us", microseconds(settled)},
       {"fetched", absl::StrCat(settled.all.fetched)},
       {"tried_rows", absl::StrCat(current.all.rows)},
       {"tried_us", microseconds(current)},
       {"tried_fetched", absl::StrCat(current.all.fetched)}});
  }
  Rest();
  return kept;
}

void AdaptiveFilter::Rest() {
  if (rest_left == 0) {
    windows_of_rest *= 2;
    rest_left = windows_of_rest;
  }
  Begin(Phase::REST, std::exchange(rest_left, 0));
}

bool AdaptiveFilter::DropsCheaper(idx_t behind, idx_t before) const {
  const auto spent = [&](idx_t filter) {
    const auto& effort = settled.efforts[filter];
    return timed ? Cost(effort)
                 : static_cast<double>(*order.prices[filter] * effort.rows);
  };
  return spent(behind) * CLEARLY *
           static_cast<double>(settled.efforts[before].dropped) <
         spent(before) * static_cast<double>(settled.efforts[behind].dropped);
}

bool AdaptiveFilter::MoveCheaperForward() {
  auto& permutation = order.permutation;
  bool moved = false;
  for (idx_t i = permutation.size() - 1; i-- > 0;) {
    if (DropsCheaper(permutation[i + 1], permutation[i]) && CanSwap(i)) {
      std::swap(permutation[i], permutation[i + 1]);
      moved = true;
    }
  }
  return moved;
}

bool AdaptiveFilter::MoveNextToFront() {
  auto& permutation = order.permutation;
  const auto from = 1 + tries++ % (permutation.size() - 1);
  auto to = from;
  while (to > 0 && CanSwap(to - 1)) {
    std::swap(permutation[to - 1], permutation[to]);
    to--;
  }
  return to != from;
}

void AdaptiveFilter::LogReorder(
  std::string_view action,
  std::vector<std::pair<std::string, std::string>> info) const {
  if (!logger) {
    return;
  }
  info.emplace(info.begin(), "action", action);
  DUCKDB_LOG(logger, AdaptiveFilterLogType, "REORDER", log_file_path,
             order.permutation, info);
}

}  // namespace duckdb
