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

#include <functional>
#include <set>
#include <span>
#include <vector>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/helper.hpp"
#include "server/execution/explain/output_type.hpp"
#include "server/session/profiler/metric_type.hpp"
#include "server/session/profiler/metrics.hpp"
#include "server/session/progress/bar.hpp"

namespace duckdb {

struct QueryProfileResult;
enum class ProfilingParameterNames : uint8_t {
  FORMAT,
  COVERAGE,
  SAVE_LOCATION,
  METRICS,
};

class GatheredMetrics {
 public:
  GatheredMetrics() = default;
  explicit GatheredMetrics(std::span<const std::string> tracked_metrics);
  GatheredMetrics(GatheredMetrics&) = default;
  GatheredMetrics& operator=(const GatheredMetrics&) = default;

 public:
  void ResetMetrics();
  //! Returns true if this metric is enabled (and should therefore be collected
  //! and output).
  bool MetricIsTracked(std::string_view key) const;
  void SetMetric(std::string_view key, idx_t value);
  void SetMetric(std::string_view key, double value);
  void SetMetric(std::string_view key, std::string_view value);
  void SetMetric(std::string_view key, const std::string& value) {
    SetMetric(key, std::string_view(value));
  }
  void SetMetric(std::string_view key, const char* value) {
    SetMetric(key, std::string_view(value));
  }

  template<typename T>
  bool MetricIsTracked() const {
    return MetricIsTracked(T::Name);
  }

  bool AnyOperatorMetricTracked() const {
    std::string operator_prefix = "operator.";
    if (MetricIsTracked(operator_prefix)) {
      return true;
    }
    for (const auto& key : tracked_exact) {
      if (key.size() > operator_prefix.size() &&
          key.compare(0, operator_prefix.size(), operator_prefix) == 0) {
        return true;
      }
    }
    return false;
  }

  template<typename T>
  void SetMetric(const typename T::METRIC_TYPE& value) {
    SetMetric(T::Name, value);
  }

  const profiler_metrics_t& GetMetrics() const { return metrics; }

 public:
  void WriteMetricsToLog(ClientContext& context) const;
  //! Copy all enabled metrics into a QueryProfileResult node using lowercase
  //! string keys
  void MetricsToProfileResult(QueryProfileResult& result) const;

 private:
  void InitTrackedMetrics(std::span<const std::string> patterns);

 private:
  //! When tracked_metrics contains "*", all metrics are enabled and pattern
  //! matching is skipped.
  bool track_all = false;
  //! Exact metric names from tracked_metrics globs with no wildcard characters.
  irs::containers::FlatHashSet<std::string> tracked_exact;
  //! Prefix strings from tracked_metrics patterns of the form "prefix*" (stored
  //! without the trailing '*').
  std::set<std::string, std::less<>> tracked_prefixes;
  //! Arbitrary glob patterns from tracked_metrics that don't fit the prefix
  //! category.
  std::vector<std::string> tracked_globs;
  //! Contains all enabled metrics.
  profiler_metrics_t metrics;
};

}  // namespace duckdb
