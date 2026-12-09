//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/profiler/gathered_metrics.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/enums/output_type.hpp"
#include "iresearch/common/progress_bar/progress_bar.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/common/unordered_set.hpp"
#include "iresearch/common/constants.hpp"
#include "iresearch/common/enums/metric_type.hpp"
#include "iresearch/common/set.hpp"
#include "iresearch/main/profiler/metrics.hpp"

namespace duckdb {

struct QueryProfileResult;
enum class ProfilingParameterNames : uint8_t { FORMAT, COVERAGE, SAVE_LOCATION, MODE, METRICS };

class GatheredMetrics {
public:
	GatheredMetrics() = default;
	explicit GatheredMetrics(const vector<string> &tracked_metrics);
	GatheredMetrics(GatheredMetrics &) = default;
	GatheredMetrics &operator=(GatheredMetrics const &) = default;

public:
	void ResetMetrics();
	//! Returns true if this metric is enabled (and should therefore be collected and output).
	bool MetricIsTracked(std::string_view key) const;
	void SetMetric(std::string_view key, Value new_value);
	void SetMetric(std::string_view key, idx_t value);
	void SetMetric(std::string_view key, double value);
	void SetMetric(std::string_view key, std::string_view value);
	void SetMetric(std::string_view key, const string &value) {
		SetMetric(key, std::string_view(value));
	}
	void SetMetric(std::string_view key, const char *value) {
		SetMetric(key, std::string_view(value));
	}

	template <class T>
	bool MetricIsTracked() const {
		return MetricIsTracked(T::Name);
	}

	bool AnyOperatorMetricTracked() const {
		string operator_prefix = "operator.";
		if (MetricIsTracked(operator_prefix)) {
			return true;
		}
		for (const auto &key : tracked_exact) {
			if (key.size() > operator_prefix.size() && key.compare(0, operator_prefix.size(), operator_prefix) == 0) {
				return true;
			}
		}
		return false;
	}

	template <class T>
	void SetMetric(const typename T::METRIC_TYPE &value) {
		SetMetric(T::Name, value);
	}

	const profiler_metrics_t &GetMetrics() const {
		return metrics;
	}

public:
	void WriteMetricsToLog(ClientContext &context) const;
	//! Copy all enabled metrics into a QueryProfileResult node using lowercase string keys
	void MetricsToProfileResult(QueryProfileResult &result) const;

private:
	void InitTrackedMetrics(const vector<string> &patterns);

private:
	//! When tracked_metrics contains "*", all metrics are enabled and pattern matching is skipped.
	bool track_all = false;
	//! Exact metric names from tracked_metrics globs with no wildcard characters.
	unordered_set<string> tracked_exact;
	//! Prefix strings from tracked_metrics patterns of the form "prefix*" (stored without the trailing '*').
	set<string> tracked_prefixes;
	//! Arbitrary glob patterns from tracked_metrics that don't fit the prefix category.
	vector<string> tracked_globs;
	//! Contains all enabled metrics.
	profiler_metrics_t metrics;
};

} // namespace duckdb
