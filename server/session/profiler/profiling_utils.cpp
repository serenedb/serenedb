#include "iresearch/main/profiler/profiling_utils.hpp"
#include "iresearch/common/string_util.hpp"

namespace duckdb {

void QueryMetrics::FinalizeMetrics(GatheredMetrics &info) {
	info.SetMetric<MetricQuerySQL>(query_sql);
	for (const auto &[key, ns] : string_timings) {
		info.SetMetric(key, static_cast<double>(ns) / 1e9);
	}
	info.SetMetric<MetricIOTotalBytesRead>(GetBytesRead());
	info.SetMetric<MetricIOTotalReadOperations>(GetReadOperations());
	info.SetMetric<MetricIOTotalReadTime>(GetReadTime());
	info.SetMetric<MetricIOTotalBytesWritten>(GetBytesWritten());
	info.SetMetric<MetricIOTotalWriteOperations>(GetWriteOperations());
	info.SetMetric<MetricIOTotalWriteTime>(GetWriteTime());
	info.SetMetric<MetricSystemBlockedThreadTime>(blocked_thread_time);
	info.SetMetric<MetricSystemPeakBufferMemory>(system_peak_buffer_memory);
	info.SetMetric<MetricSystemPeakStreamingBufferSize>(system_peak_streaming_buffer_size);
	info.SetMetric<MetricSystemPeakTempDirSize>(system_peak_temp_dir_size);
	info.SetMetric<MetricSystemTotalBytesSpilled>(GetBytesSpilled());
	info.SetMetric<MetricSystemTotalMemoryAllocated>(GetTotalMemoryAllocated());
}

QueryMetrics::QueryMetrics() {
	Reset();
}

QueryMetrics::~QueryMetrics() = default;

} // namespace duckdb
