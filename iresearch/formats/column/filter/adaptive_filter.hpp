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
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/runtime/filter_reorder.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/runtime/log/type.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/system/thread.hpp"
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
  int64_t since = 0;
  int64_t ahead_of_cpu = 0;
  bool looks = false;
};

enum class AdaptiveFilterSource : uint8_t {
  INITIAL,
  SEEDED,
};

struct FilterOrder {
  static FilterOrder AsGiven(idx_t count, std::optional<idx_t> price = {});

  std::vector<idx_t> permutation;
  std::vector<std::optional<idx_t>> prices;
  std::vector<bool> can_throw;
  std::vector<idx_t> positions;
  FilterReorder reorder = FilterReorder::ALWAYS;
  bool fixed = false;
};

class AdaptiveFilter {
 public:
  struct Effort {
    int64_t ticks = 0;
    idx_t rows = 0;
    idx_t dropped = 0;
    idx_t fetched = 0;
  };

  explicit AdaptiveFilter(FilterOrder order,
                          int64_t (*preemptions)() = ThreadUtil::Preemptions);

 public:
  bool Remap(const std::vector<idx_t>& new_ids);

  bool WasMeasured() const { return was_measured; }

  AdaptiveFilterState BeginFilter() const {
    AdaptiveFilterState state;
    state.looks = !order.fixed && phase != Phase::REST;
    if (state.looks && timed) {
      state.since = Now();
      state.ahead_of_cpu = by_cpu_time ? TimePoint::Now() - state.since : 0;
    }
    return state;
  }
  void Passed(AdaptiveFilterState& state, idx_t place, idx_t rows, idx_t left,
              idx_t fetched = 0) {
    if (!state.looks) {
      return;
    }
    const auto since = std::exchange(state.since, timed ? Now() : 0);
    Count(place, {state.since - since, rows, rows - left, fetched});
  }
  void Count(idx_t place, const Effort& effort);
  void CountWait(int64_t ticks) { waited += ticks; }
  bool EndFilter(const AdaptiveFilterState& state) {
    if (order.fixed) {
      return false;
    }
    was_measured = true;
    if (state.looks && by_cpu_time) {
      CountWait(TimePoint::Now() - state.since - state.ahead_of_cpu);
    }
    return (--windows_left == 0 || (phase == Phase::TRY && !CanStillWin())) &&
           EndPhase();
  }

  void LookAtNewData();

  const std::vector<idx_t>& GetPermutation() const { return order.permutation; }

  void SetLogger(std::shared_ptr<Logger> logger, std::string file_path = "",
                 AdaptiveFilterSource source = AdaptiveFilterSource::INITIAL);

 private:
  static constexpr idx_t WINDOWS_PER_LOOK = 20;
  static constexpr double CLEARLY = 1.25;
  static constexpr double WITHOUT_EVIDENCE = 2;

  enum class Phase : uint8_t {
    LOOK,
    TRY,
    REST,
  };

  struct Look {
    std::vector<Effort> efforts;
    Effort all;
  };

  std::vector<std::pair<std::string, std::string>> BuildInitInfo(
    AdaptiveFilterSource source) const;
  int64_t Now() const {
    return by_cpu_time ? TimePoint::FromNanos(ThreadUtil::CpuNanos())
                       : TimePoint::Now();
  }
  bool CanSwap(idx_t idx) const;
  double Cost(const Effort& effort) const {
    return static_cast<double>(effort.ticks) +
           wait_per_byte * static_cast<double>(effort.fetched);
  }
  bool CanStillWin() const {
    return Cost(current.all) * needed < Cost(settled.all);
  }
  bool WasFaster() const {
    return Cost(current.all) * needed * static_cast<double>(settled.all.rows) <
           Cost(settled.all) * static_cast<double>(current.all.rows);
  }
  bool DropsCheaper(idx_t behind, idx_t before) const;
  bool MoveCheaperForward();
  bool MoveNextToFront();
  void Begin(Phase next, idx_t windows = WINDOWS_PER_LOOK);
  bool EndPhase();
  bool EndLook();
  bool EndTry();
  void Rest();
  void LogReorder(std::string_view action,
                  std::vector<std::pair<std::string, std::string>> info) const;

 private:
  FilterOrder order;
  std::vector<idx_t> settled_order;
  Look settled;
  Look current;
  double needed = 1;
  idx_t windows_left = 0;
  idx_t windows_of_rest = WINDOWS_PER_LOOK;
  idx_t rest_left = 0;
  idx_t tries = 0;
  Phase phase = Phase::LOOK;
  bool timed = false;
  int64_t (*preemptions)();
  int64_t preemptions_before = 0;
  bool was_measured = false;
  bool by_cpu_time = false;
  int64_t waited = 0;
  idx_t fetched = 0;
  double wait_per_byte = 0;
  std::shared_ptr<Logger> logger;
  std::string log_file_path;
};

}  // namespace duckdb
