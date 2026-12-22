#include "server/function/table/listing_function.hpp"
#include "server/catalog/sdb/functions/system_functions.hpp"
#include "server/session/profiler/metrics_manager.hpp"

namespace duckdb {
namespace {

constexpr std::tuple METRIC_COLUMNS {
    Col {"metric_name", &MetricInfo::name},
    Col {"metric_type", &MetricInfo::metric_type},
    Col {"description", &MetricInfo::description},
    Col {"unit", &MetricInfo::unit},
};

ListedRows<MetricInfo> ListMetrics(ClientContext &context, TableFunctionInitInput &) {
	return MetricsManager::Get(context).GetAllMetrics();
}

} // namespace

void DuckDBMetricsFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(ListingFunction<METRIC_COLUMNS, ListMetrics>("sdb_available_metrics"));
}

} // namespace duckdb
