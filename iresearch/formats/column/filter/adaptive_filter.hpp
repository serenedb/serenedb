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

enum class AdaptiveFilterSource : uint8_t {
  INITIAL,
  SEEDED,
};

struct FilterOrder {
  static constexpr idx_t EXPENSIVE = 100;

  static FilterOrder AsGiven(std::vector<double> prices);
  static FilterOrder ByPrice(std::vector<double> prices);

  std::vector<idx_t> permutation;
  std::vector<double> prices;
  std::vector<bool> on_texts;
  std::vector<bool> can_throw;
  std::vector<idx_t> positions;
  FilterReorder reorder = FilterReorder::ALWAYS;
  bool fixed = false;
};

class AdaptiveFilter {
 public:
  explicit AdaptiveFilter(FilterOrder order);

 public:
  void SetAnswersKnown(idx_t filter, bool known) {
    counts[filter].answers_known = known;
  }
  void Adapt();
  void Count(idx_t filter, idx_t rows, idx_t decided) {
    Count(filter, rows, decided, rows);
  }
  void Count(idx_t filter, idx_t rows, idx_t decided, idx_t answered);

  bool Remap(const std::vector<idx_t>& new_ids);

  bool WasMeasured() const;

  const std::vector<idx_t>& GetPermutation() const { return order.permutation; }

  void SetLogger(std::shared_ptr<Logger> logger, std::string file_path = "",
                 AdaptiveFilterSource source = AdaptiveFilterSource::INITIAL);

 private:
  std::vector<std::pair<std::string, std::string>> BuildInitInfo(
    AdaptiveFilterSource source) const;
  bool CanSwap(idx_t idx) const;
  double PricePerDecision(idx_t filter, idx_t next) const;
  bool IsTimed(idx_t filter) const;

 private:
  struct Counts {
    double rows = 0;
    double decided = 0;
    double texts_saved = 0;
    uint32_t windows_to_time = 0;
    uint32_t times_measured = 0;
    bool answers_known = false;
  };

  FilterOrder order;
  std::vector<Counts> counts;
  int64_t started = 0;
  std::shared_ptr<Logger> logger;
  std::string log_file_path;
};

}  // namespace duckdb
