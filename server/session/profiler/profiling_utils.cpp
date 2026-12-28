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

#include "server/session/profiler/profiling_utils.hpp"

#include "iresearch/utils/string/util.hpp"

namespace duckdb {

void QueryMetrics::FinalizeMetrics(const QueryCounters& counters,
                                   GatheredMetrics& info) {
  info.SetMetric<MetricQuerySQL>(query_sql);
  for (const auto& [key, ns] : string_timings) {
    info.SetMetric(key, static_cast<double>(ns) / 1e9);
  }
  info.SetMetric<MetricIOTotalBytesRead>(counters.bytes_read.load());
  info.SetMetric<MetricIOTotalReadOperations>(counters.read_operations.load());
  info.SetMetric<MetricIOTotalReadTime>(
    static_cast<double>(counters.read_time_us.load()) / 1e6);
  info.SetMetric<MetricIOTotalBytesWritten>(counters.bytes_written.load());
  info.SetMetric<MetricIOTotalWriteOperations>(
    counters.write_operations.load());
  info.SetMetric<MetricIOTotalWriteTime>(
    static_cast<double>(counters.write_time_us.load()) / 1e6);
  info.SetMetric<MetricSystemBlockedThreadTime>(blocked_thread_time);
  info.SetMetric<MetricSystemPeakBufferMemory>(system_peak_buffer_memory);
  info.SetMetric<MetricSystemPeakStreamingBufferSize>(
    system_peak_streaming_buffer_size);
  info.SetMetric<MetricSystemPeakTempDirSize>(system_peak_temp_dir_size);
  info.SetMetric<MetricSystemTotalBytesSpilled>(counters.bytes_spilled.load());
  info.SetMetric<MetricSystemTotalMemoryAllocated>(
    counters.total_memory_allocated.load());
}

QueryMetrics::~QueryMetrics() = default;

}  // namespace duckdb
