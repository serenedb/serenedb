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

#include <absl/strings/match.h>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb {

typedef irs::containers::FlatHashMap<std::string, Value> profiler_metrics_t;

class MetricsUtils {
 public:
  template<typename T>
  static bool IsMetric(const std::string& metric_name) {
    return metric_name == T::Name;
  }

  static bool MetricInGroup(const std::string& metric_name,
                            const std::string& group_name) {
    if (metric_name.size() < group_name.size() + 1) {
      return false;
    }
    if (!absl::StartsWith(metric_name, group_name)) {
      return false;
    }
    return metric_name[group_name.size()] == '.';
  }
};

}  // namespace duckdb
