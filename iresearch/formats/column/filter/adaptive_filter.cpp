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
#include <absl/strings/str_join.h>

#include <magic_enum/magic_enum.hpp>
#include <ranges>
#include <vector>

#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/runtime/log/message.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/system/time_point.hpp"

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

FilterOrder FilterOrder::AsGiven(std::vector<double> prices) {
  FilterOrder order{.prices = std::move(prices)};
  order.on_texts.resize(order.prices.size());
  order.permutation.resize(order.prices.size());
  absl::c_iota(order.permutation, 0);
  return order;
}

FilterOrder FilterOrder::ByPrice(std::vector<double> prices) {
  auto order = AsGiven(std::move(prices));
  absl::c_stable_sort(order.permutation, [&](idx_t left, idx_t right) {
    return order.prices[left] < order.prices[right];
  });
  return order;
}

AdaptiveFilter::AdaptiveFilter(FilterOrder order_p)
  : order(std::move(order_p)), counts(order.permutation.size()) {
  order.fixed |= order.reorder == FilterReorder::NEVER;
  for (idx_t i = 0; i < counts.size(); i++) {
    if (!order.fixed && order.prices[i] >= FilterOrder::EXPENSIVE) {
      order.prices[i] = FilterOrder::EXPENSIVE;
      counts[i].windows_to_time = 2;
    }
  }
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
  const auto old_order = order;
  const auto old_counts = counts;
  for (idx_t i = 0; i < old_to_new.size(); i++) {
    order.prices[old_to_new[i]] = old_order.prices[i];
    order.on_texts[old_to_new[i]] = old_order.on_texts[i];
    counts[old_to_new[i]] = old_counts[i];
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

bool AdaptiveFilter::WasMeasured() const {
  return absl::c_any_of(counts, [](const Counts& c) { return c.rows != 0; });
}

double AdaptiveFilter::PricePerDecision(idx_t filter, idx_t next) const {
  constexpr double ROWS_ASSUMED = STANDARD_VECTOR_SIZE;
  constexpr double PRICE_OF_LOOKUP = 6;
  const auto& count = counts[filter];
  const auto price = count.answers_known
                       ? std::min(PRICE_OF_LOOKUP, order.prices[filter])
                       : order.prices[filter];
  const auto saved = order.on_texts[next] ? count.texts_saved : count.decided;
  return price * (count.rows + ROWS_ASSUMED) / (saved + ROWS_ASSUMED);
}

bool AdaptiveFilter::IsTimed(idx_t filter) const {
  return counts[filter].windows_to_time != 0 && !counts[filter].answers_known &&
         filter == order.permutation.front();
}

void AdaptiveFilter::Count(idx_t filter, idx_t rows, idx_t decided,
                           idx_t answered) {
  constexpr double PRICE_OF_NANOSECOND = 12;
  constexpr idx_t PRICE_OF_SINGLE_TEXT = 4;
  auto& count = counts[filter];
  count.rows += static_cast<double>(rows);
  count.decided += static_cast<double>(decided);
  count.texts_saved += static_cast<double>(
    rows - std::min(rows, (rows - decided) * PRICE_OF_SINGLE_TEXT));
  if (IsTimed(filter)) {
    const bool answers_block = answered > rows;
    count.windows_to_time -= !answers_block;
    if (answers_block || count.windows_to_time == 0) {
      const auto spent = TimePoint::ThreadNanos() - started;
      const auto measured = static_cast<double>(spent) * PRICE_OF_NANOSECOND /
                            static_cast<double>(answered);
      auto& price = order.prices[filter];
      price += (measured - price) / ++count.times_measured;
    }
  }
}

void AdaptiveFilter::Adapt() {
  constexpr double ROWS_REMEMBERED = DEFAULT_ROW_GROUP_SIZE;
  if (order.fixed) {
    return;
  }
  bool changed = false;
  auto& permutation = order.permutation;
  for (idx_t i = 1; i < permutation.size(); i++) {
    auto& first = permutation[i - 1];
    auto& second = permutation[i];
    if (PricePerDecision(second, first) < PricePerDecision(first, second) &&
        CanSwap(i - 1)) {
      std::swap(first, second);
      changed = true;
    }
  }
  const auto front = permutation.front();
  const bool front_forgets = counts[front].rows > ROWS_REMEMBERED;
  for (const auto i : permutation | std::views::reverse) {
    auto& count = counts[i];
    if (count.rows > ROWS_REMEMBERED ||
        (front_forgets && order.prices[i] * 2 < PricePerDecision(front, i))) {
      count.rows /= 2;
      count.decided /= 2;
      count.texts_saved /= 2;
    }
  }
  if (IsTimed(permutation.front())) {
    started = TimePoint::ThreadNanos();
  }
  if (changed && logger) {
    DUCKDB_LOG(logger, AdaptiveFilterLogType, "REORDER", log_file_path,
               permutation,
               (std::vector<std::pair<std::string, std::string>>{}));
  }
}

}  // namespace duckdb
