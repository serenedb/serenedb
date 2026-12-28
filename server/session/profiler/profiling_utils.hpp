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

#include "iresearch/runtime/query_counters.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/system/profiler.hpp"
#include "server/session/profiler/gathered_metrics.hpp"
#include "server/session/profiler/metric_type.hpp"
#include "server/session/profiler/profiling_node.hpp"

namespace duckdb {

struct MetricsTimer;

// Top level query metrics
struct QueryMetrics {
 public:
  ~QueryMetrics();

  idx_t system_peak_buffer_memory = 0;
  idx_t system_peak_streaming_buffer_size = 0;
  idx_t system_peak_temp_dir_size = 0;
  double blocked_thread_time = 0;

  std::string query_sql;

  void UpdateMetric(std::string_view key, idx_t addition) {
    string_timings[key] += addition;
  }

  double GetStringMetricInSeconds(std::string_view key) const {
    auto it = string_timings.find(key);
    if (it == string_timings.end()) {
      return 0.0;
    }
    return static_cast<double>(it->second) / 1e9;
  }

  const irs::containers::FlatHashMap<std::string, idx_t>& GetMetricTimings()
    const {
    return string_timings;
  }

  void Reset() {
    latency_timer.reset();
    string_timings.clear();
    query_sql = "";
    system_peak_buffer_memory = 0;
    system_peak_streaming_buffer_size = 0;
    system_peak_temp_dir_size = 0;
    blocked_thread_time = 0;
  }

  //! Write all query-level metrics into the given GatheredMetrics.
  void FinalizeMetrics(const QueryCounters& counters, GatheredMetrics& info);

 private:
  // String-keyed timings for optimizer, storage and phase timing metrics
  irs::containers::FlatHashMap<std::string, idx_t> string_timings;

 public:
  // Declared after string_timings so it is destroyed first; its destructor
  // writes to string_timings.
  std::unique_ptr<MetricsTimer> latency_timer;
};

struct MetricsTimer {
 public:
  MetricsTimer() : metric_name(""), is_active(false) {}
  MetricsTimer(QueryMetrics& query_metrics, std::string key,
               const bool is_active = true)
    : query_metrics(query_metrics),
      metric_name(std::move(key)),
      is_active(is_active) {
    if (!is_active) {
      return;
    }
    profiler.Start();
  }
  ~MetricsTimer() {
    if (is_active && !Exception::UncaughtException()) {
      EndTimer();
    }
  }
  // disable copy constructors
  MetricsTimer(const MetricsTimer& other) = delete;
  MetricsTimer& operator=(const MetricsTimer&) = delete;
  //! enable move constructors
  MetricsTimer(MetricsTimer&& other) noexcept : is_active(false) {
    std::swap(query_metrics, other.query_metrics);
    std::swap(metric_name, other.metric_name);
    std::swap(profiler, other.profiler);
    std::swap(is_active, other.is_active);
  }
  MetricsTimer& operator=(MetricsTimer&& other) noexcept {
    std::swap(query_metrics, other.query_metrics);
    std::swap(metric_name, other.metric_name);
    std::swap(profiler, other.profiler);
    std::swap(is_active, other.is_active);
    return *this;
  }

  // Automatically called in the destructor.
  void EndTimer() {
    if (!is_active) {
      return;
    }
    is_active = false;
    profiler.End();
    query_metrics->UpdateMetric(metric_name, profiler.ElapsedNanos());
  }

  void Reset() {
    if (!is_active) {
      return;
    }
    profiler.Reset();
    is_active = false;
  }

 private:
  optional_ptr<QueryMetrics> query_metrics;
  std::string metric_name;
  Profiler profiler;
  bool is_active;
};

}  // namespace duckdb
