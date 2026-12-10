#include "iresearch/main/profiler/metrics_manager.hpp"
#include "iresearch/main/profiler/metrics.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/common/enums/optimizer_type.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/enum_util.hpp"

namespace duckdb {

namespace {

struct MetricDescriptor {
	const char *name;
	const char *metric_type;
	const char *description;
	const char *unit;
};

} // namespace

// clang-format off
#define DUCKDB_METRIC(METRIC) \
	{METRIC::Name, METRIC::TypeStr, METRIC::Description, METRIC::Unit}
#define FINAL_METRIC \
	{nullptr, nullptr, nullptr, nullptr}

static const MetricDescriptor internal_metrics[] = {
#include "iresearch/main/profiler/metrics_manager.gen.inc"
	FINAL_METRIC,
};
// clang-format on

#undef DUCKDB_METRIC
#undef FINAL_METRIC

MetricsManager &MetricsManager::Get(ClientContext &context) {
	return DatabaseInstance::GetDatabase(context).GetMetricsManager();
}

MetricsManager &MetricsManager::Get(DatabaseInstance &db) {
	return db.GetMetricsManager();
}

idx_t MetricsManager::GetMetricCount() const {
	lock_guard<mutex> guard(registered_metrics_lock);
	idx_t count = sizeof(internal_metrics) / sizeof(MetricDescriptor) - 1;
	count += static_cast<idx_t>(OptimizerType::PARTIAL_AGGREGATE_PUSHDOWN) -
	         static_cast<idx_t>(OptimizerType::EXPRESSION_REWRITER) + 1;
	count += registered_metrics.size();
	return count;
}

vector<MetricInfo> MetricsManager::GetAllMetrics() const {
	lock_guard<mutex> guard(registered_metrics_lock);
	vector<MetricInfo> result;
	for (idx_t i = 0; internal_metrics[i].name; i++) {
		MetricInfo info;
		info.name = internal_metrics[i].name;
		info.metric_type = internal_metrics[i].metric_type;
		info.description = internal_metrics[i].description;
		info.unit = internal_metrics[i].unit;
		result.push_back(std::move(info));
	}
	// Optimizer metrics are generated at runtime from the OptimizerType enum.
	for (auto opt = static_cast<uint32_t>(OptimizerType::EXPRESSION_REWRITER);
	     opt <= static_cast<uint32_t>(OptimizerType::PARTIAL_AGGREGATE_PUSHDOWN); opt++) {
		auto opt_type = static_cast<OptimizerType>(opt);
		string opt_name = StringUtil::Lower(EnumUtil::ToString(opt_type));
		MetricInfo info;
		info.name = "optimizer." + opt_name;
		info.metric_type = "double";
		info.description = "Time spent in the " + opt_name + " optimizer";
		info.unit = "seconds";
		result.push_back(std::move(info));
	}
	// Extension-registered metrics.
	for (const auto &m : registered_metrics) {
		result.push_back(m);
	}
	return result;
}

void MetricsManager::RegisterMetric(MetricInfo info) {
	lock_guard<mutex> guard(registered_metrics_lock);
	for (const auto &existing : registered_metrics) {
		if (existing.name == info.name) {
			return; // silently ignore duplicate
		}
	}
	registered_metrics.push_back(std::move(info));
}

} // namespace duckdb
