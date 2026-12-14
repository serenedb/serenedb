//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/profiler/metrics_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include <absl/synchronization/mutex.h>
#include <vector>
#include "iresearch/main/profiler/metric_info.hpp"

namespace duckdb {

class ClientContext;
class DatabaseInstance;

//! MetricsManager holds descriptors for every metric known to the system:
//! the statically compiled set (from src/common/metrics.json), optimizer
//! metrics generated at runtime from the OptimizerType enum, and any
//! additional metrics registered by extensions at runtime.
class MetricsManager {
public:
	MetricsManager() = default;

	DUCKDB_API static MetricsManager &Get(ClientContext &context);
	DUCKDB_API static MetricsManager &Get(DatabaseInstance &db);

	//! Returns a snapshot of all known metrics.
	DUCKDB_API std::vector<MetricInfo> GetAllMetrics() const;

	//! Register an extension-defined metric. Silently ignores duplicates (same name).
	DUCKDB_API void RegisterMetric(MetricInfo info);

private:
	mutable absl::Mutex registered_metrics_lock;
	std::vector<MetricInfo> registered_metrics;
};

} // namespace duckdb
