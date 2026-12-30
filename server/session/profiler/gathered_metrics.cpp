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

#include "server/session/profiler/gathered_metrics.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/log/manager.hpp"
#include "iresearch/utils/string/glob.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/function/scalar/string/string_common.hpp"
#include "server/session/log_types.hpp"
#include "server/session/profiler/metric_info.hpp"
#include "server/session/profiler/profiling_utils.hpp"
#include "server/session/profiler/query_profiler.hpp"

namespace duckdb {

static bool IsPrefixPattern(std::string_view pattern) {
  if (pattern.empty() || pattern.back() != '*') {
    return false;
  }
  for (idx_t i = 0; i + 1 < pattern.size(); i++) {
    if (pattern[i] == '*' || pattern[i] == '?' || pattern[i] == '[') {
      return false;
    }
  }
  return true;
}

GatheredMetrics::GatheredMetrics(std::span<const std::string> tracked_metrics) {
  InitTrackedMetrics(tracked_metrics);
  ResetMetrics();
}

void GatheredMetrics::InitTrackedMetrics(
  std::span<const std::string> patterns) {
  for (const auto& pattern : patterns) {
    if (pattern == "*") {
      track_all = true;
      return;
    } else if (!FileSystem::HasGlob(pattern)) {
      tracked_exact.insert(pattern);
    } else if (IsPrefixPattern(pattern)) {
      tracked_prefixes.insert(pattern.substr(0, pattern.size() - 1));
    } else {
      tracked_globs.push_back(pattern);
    }
  }
}

void GatheredMetrics::ResetMetrics() { metrics.clear(); }

bool GatheredMetrics::MetricIsTracked(std::string_view key) const {
  if (track_all) {
    return true;
  }
  // Exact match from tracked_metrics
  if (tracked_exact.find(key) != tracked_exact.end()) {
    return true;
  }
  // Prefix match: walk backwards from the largest prefix <= key
  {
    auto it = tracked_prefixes.upper_bound(key);
    while (it != tracked_prefixes.begin()) {
      --it;
      const auto& prefix = *it;
      if (prefix.size() <= key.size() &&
          key.compare(0, prefix.size(), prefix) == 0) {
        return true;
      }
    }
  }
  // Arbitrary glob patterns
  for (const auto& glob : tracked_globs) {
    if (Glob(key.data(), key.size(), glob.c_str(), glob.size())) {
      return true;
    }
  }
  return false;
}

bool GatheredMetrics::AnyOperatorMetricTracked() const {
  return absl::c_any_of(AllMetrics(), [&](const MetricInfo& metric) {
    return metric.name.starts_with("operator.") && MetricIsTracked(metric.name);
  });
}

void GatheredMetrics::SetMetric(std::string_view key, idx_t value) {
  if (!MetricIsTracked(key)) {
    return;
  }
  metrics[key] = Value::UBIGINT(value);
}

void GatheredMetrics::SetMetric(std::string_view key, double value) {
  if (!MetricIsTracked(key)) {
    return;
  }
  metrics[key] = Value::DOUBLE(value);
}

void GatheredMetrics::SetMetric(std::string_view key, std::string_view value) {
  if (!MetricIsTracked(key)) {
    return;
  }
  metrics[key] = Value(value);
}

void GatheredMetrics::WriteMetricsToLog(ClientContext& context) const {
  auto& logger = Logger::Get(context);
  if (logger.ShouldLog(MetricsLogType::NAME, MetricsLogType::LEVEL)) {
    for (const auto& entry : metrics) {
      logger.WriteLog(
        MetricsLogType::NAME, MetricsLogType::LEVEL,
        MetricsLogType::ConstructLogMessage(entry.first, entry.second));
    }
  }
}

static QueryProfileResult& GetOrCreateObject(QueryProfileResult& parent,
                                             std::string_view key) {
  for (auto& child : parent.children) {
    if (child->kind == QueryProfileResultKind::OBJECT && child->key == key) {
      return *child;
    }
  }
  return parent.AddObject(key);
}

static void AddMetricToResult(QueryProfileResult& obj, std::string_view key,
                              const Value& value) {
  auto dot_pos = key.find('.');
  if (dot_pos == std::string::npos) {
    obj.AddValue(key, value);
  } else {
    auto prefix = key.substr(0, dot_pos);
    auto suffix = key.substr(dot_pos + 1);
    auto& sub_obj = GetOrCreateObject(obj, prefix);
    AddMetricToResult(sub_obj, suffix, value);
  }
}

void GatheredMetrics::MetricsToProfileResult(QueryProfileResult& result) const {
  for (auto& entry : metrics) {
    AddMetricToResult(result, entry.first, entry.second);
  }
}

}  // namespace duckdb
