#include "iresearch/main/profiler/metrics_manager.hpp"
#include "iresearch/main/profiler/metrics.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/common/enums/optimizer_type.hpp"
#include "iresearch/common/string_util.hpp"
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <magic_enum/magic_enum.hpp>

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

std::vector<MetricInfo> MetricsManager::GetAllMetrics() const {
	absl::MutexLock guard(registered_metrics_lock);
	std::vector<MetricInfo> result;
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
		std::string opt_name = absl::AsciiStrToLower(magic_enum::enum_name(opt_type));
		MetricInfo info;
		info.name = absl::StrCat("optimizer.", opt_name);
		info.metric_type = "double";
		info.description = absl::StrCat("Time spent in the ", opt_name, " optimizer");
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
	absl::MutexLock guard(registered_metrics_lock);
	for (const auto &existing : registered_metrics) {
		if (existing.name == info.name) {
			return; // silently ignore duplicate
		}
	}
	registered_metrics.push_back(std::move(info));
}

} // namespace duckdb
