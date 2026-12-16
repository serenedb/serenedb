#include "iresearch/function/table/system_functions.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/profiler/metrics_manager.hpp"

namespace duckdb {

struct DuckDBMetricsData : public GlobalTableFunctionState {
	DuckDBMetricsData() : offset(0) {
	}

	std::vector<MetricInfo> metrics;
	idx_t offset;
};

static std::unique_ptr<FunctionData> DuckDBMetricsBind(ClientContext &context, TableFunctionBindInput &input,
                                                  std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	names.emplace_back("metric_name");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("metric_type");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("description");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("unit");
	return_types.emplace_back(LogicalType::VARCHAR);

	return nullptr;
}

std::unique_ptr<GlobalTableFunctionState> DuckDBMetricsInit(ClientContext &context, TableFunctionInitInput &input) {
	auto result = std::make_unique<DuckDBMetricsData>();
	result->metrics = MetricsManager::Get(context).GetAllMetrics();
	return std::move(result);
}

void DuckDBMetricsFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.global_state->Cast<DuckDBMetricsData>();
	if (data.offset >= data.metrics.size()) {
		return;
	}

	idx_t count = 0;
	auto &metric_name = output.data[0];
	auto &metric_type = output.data[1];
	auto &description = output.data[2];
	auto &unit = output.data[3];

	while (data.offset < data.metrics.size() && count < STANDARD_VECTOR_SIZE) {
		auto &entry = data.metrics[data.offset++];

		metric_name.Append(Value(entry.name));
		metric_type.Append(Value(entry.metric_type));
		description.Append(Value(entry.description));
		unit.Append(Value(entry.unit));
		count++;
	}
}

void DuckDBMetricsFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(TableFunction(set.SystemObjectName("available_metrics"), {}, DuckDBMetricsFunction,
	                              DuckDBMetricsBind, DuckDBMetricsInit));
}

} // namespace duckdb
