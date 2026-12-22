#include "iresearch/function/table/system_functions.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/execution/operator/helper/physical_set.hpp"
#include "iresearch/main/profiler/gathered_metrics.hpp"
#include "iresearch/function/function_set.hpp"
#include "iresearch/catalog/permissions.hpp"

#include <absl/strings/ascii.h>

namespace duckdb {

class EnableProfilingBindData : public TableFunctionData {
public:
	EnableProfilingBindData() {
	}

	Value format;
	Value coverage;
	Value save_location;
	Value metrics;
};

struct EnableProfilingState : public GlobalTableFunctionState {
	explicit EnableProfilingState(optional_idx bound_role_p) : bound_role(bound_role_p) {
	}

	optional_idx bound_role;
};

static std::unique_ptr<GlobalTableFunctionState> EnableProfilingInit(ClientContext &context, TableFunctionInitInput &input) {
	return std::make_unique<EnableProfilingState>(input.bound_role);
}

static void EnableProfiling(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto bind_data = data.bind_data->Cast<EnableProfilingBindData>();
	const auto &role = Role(context, data.global_state->Cast<EnableProfilingState>().bound_role);

	auto &config = DBConfig::GetConfig(context);
	config.CheckLock(EnableProfilingSetting::Name);
	if (!bind_data.coverage.IsNull()) {
		config.CheckLock(ProfilingCoverageSetting::Name);
	}
	if (!bind_data.save_location.IsNull()) {
		config.CheckLock(ProfilingOutputSetting::Name);
	}
	if (!bind_data.metrics.IsNull()) {
		config.CheckLock(TrackedMetricsSetting::Name);
	}

	auto &client_config = ClientConfig::GetConfig(context);
	client_config.enable_profiler = true;

	if (!bind_data.format.IsNull() && !bind_data.save_location.IsNull()) {
		auto &file_system = FileSystem::GetFileSystem(context);
		const auto file_type = file_system.ExtractExtension(bind_data.save_location.ToString());
		if (file_type != "txt" && file_type != bind_data.format.ToString()) {
			throw InvalidInputException(
			    "EnableProfiling: the save_location must be a .txt file or match the specified format.");
		}

		EnableProfilingSetting::ResetLocal(context);
		ProfilingOutputSetting::ResetLocal(context);
	}

	if (!bind_data.format.IsNull()) {
		PhysicalSet::SetVariable(context, Identifier(EnableProfilingSetting::Name), SetScope::SESSION, bind_data.format,
		                         true, &role);
	}

	if (!bind_data.coverage.IsNull()) {
		PhysicalSet::SetVariable(context, Identifier(ProfilingCoverageSetting::Name), SetScope::SESSION,
		                         bind_data.coverage, true, &role);
	}

	if (!bind_data.save_location.IsNull()) {
		PhysicalSet::SetVariable(context, Identifier(ProfilingOutputSetting::Name), SetScope::SESSION,
		                         bind_data.save_location, true, &role);
	}

	if (!bind_data.metrics.IsNull()) {
		Value metrics_value = bind_data.metrics;
		if (metrics_value.type().id() == LogicalTypeId::VARCHAR) {
			metrics_value = Value::LIST(LogicalType::VARCHAR, {metrics_value});
		}
		PhysicalSet::SetVariable(context, Identifier(TrackedMetricsSetting::Name), SetScope::SESSION, metrics_value,
		                         true, &role);
	}
}

static std::unique_ptr<FunctionData> BindEnableProfiling(ClientContext &context, TableFunctionBindInput &input,
                                                    std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	auto bind_data = std::make_unique<EnableProfilingBindData>();

	for (const auto &named_param : input.named_parameters) {
		const auto key = EnumFromString<ProfilingParameterNames>(named_param.first.GetIdentifierName());
		switch (key) {
		case ProfilingParameterNames::FORMAT:
			bind_data->format = absl::AsciiStrToLower(named_param.second.ToString());
			break;
		case ProfilingParameterNames::COVERAGE:
			bind_data->coverage = absl::AsciiStrToLower(named_param.second.ToString());
			break;
		case ProfilingParameterNames::SAVE_LOCATION:
			bind_data->save_location = named_param.second.ToString();
			break;
		case ProfilingParameterNames::METRICS:
			throw InternalException("enable_profiling: metrics is placed by position");
		}
	}

	// The metrics are placed by position however they were passed; the overload settled pattern or list of names
	bind_data->metrics = input.inputs[0];

	return_types.emplace_back(LogicalType::BOOLEAN);
	names.emplace_back("Success");

	return std::move(bind_data);
}

static void DisableProfiling(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	DBConfig::GetConfig(context).CheckLock(EnableProfilingSetting::Name);
	auto &client_config = ClientConfig::GetConfig(context);
	client_config.enable_profiler = false;
}

static std::unique_ptr<FunctionData> BindDisableProfiling(ClientContext &context, TableFunctionBindInput &input,
                                                     std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	return_types.emplace_back(LogicalType::BOOLEAN);
	names.emplace_back("Success");

	return nullptr;
}

void EnableProfilingFun::RegisterFunction(BuiltinFunctions &set) {
	// The metrics are either a single pattern or a list of names
	TableFunctionSet enable_set("enable_profiling");

	enable_set.AddFunction(TableFunction(FunctionSignature()
	                                         .AddParameter("metrics", LogicalType::VARCHAR, Value(LogicalType::VARCHAR))
	                                         .AddTypedKwargs("options", TypedKwargs()
	                                                                        .Add("format", LogicalType::VARCHAR)
	                                                                        .Add("coverage", LogicalType::VARCHAR)
	                                                                        .Add("save_location", LogicalType::VARCHAR)),
	                                     EnableProfiling, BindEnableProfiling, EnableProfilingInit));

	enable_set.AddFunction(TableFunction(FunctionSignature()
	                                         .AddParameter("metrics", LogicalType::LIST(LogicalType::VARCHAR))
	                                         .AddTypedKwargs("options", TypedKwargs()
	                                                                        .Add("format", LogicalType::VARCHAR)
	                                                                        .Add("coverage", LogicalType::VARCHAR)
	                                                                        .Add("save_location", LogicalType::VARCHAR)),
	                                     EnableProfiling, BindEnableProfiling, EnableProfilingInit));

	set.AddFunction(std::move(enable_set));

	auto disable_fun = TableFunction("disable_profiling", {}, DisableProfiling, BindDisableProfiling, nullptr, nullptr);
	set.AddFunction(std::move(disable_fun));
}

} // namespace duckdb
