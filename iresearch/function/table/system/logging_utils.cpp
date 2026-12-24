#include "iresearch/function/table/system_functions.hpp"

#include "iresearch/catalog/catalog_entry/collate_catalog_entry.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/logging/log_manager.hpp"
#include "iresearch/logging/log_storage.hpp"
#include "iresearch/logging/logging.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/database.hpp"

#include <absl/strings/ascii.h>

namespace duckdb {

class EnableLoggingBindData : public TableFunctionData {
public:
	EnableLoggingBindData() {
	}

	case_insensitive_map_t<Value> storage_config;
	LogConfig config;
	std::vector<std::string> log_types_to_set;
};

static void EnableLogging(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto bind_data = data.bind_data->Cast<EnableLoggingBindData>();

	DUCKDB_LOG_DEBUG(context, "The logging settings have been changed so you may lose warnings printed in the CLI.\n"
	                          "To continue printing warnings to the console, set storage='shell_log_storage'.")

	auto &log_manager = context.db->GetLogManager();

	// Apply the config generated from the input
	log_manager.SetConfig(*context.db, bind_data.config);

	if (bind_data.log_types_to_set.empty()) {
		log_manager.SetEnableLogging(true);
		log_manager.SetLogMode(LogMode::LEVEL_ONLY);
	} else {
		log_manager.SetEnableStructuredLoggers(bind_data.log_types_to_set);
	}

	if (!bind_data.storage_config.empty()) {
		log_manager.UpdateLogStorageConfig(*context.db, bind_data.storage_config);
	}
}

static std::unique_ptr<FunctionData> BindEnableLogging(ClientContext &context, TableFunctionBindInput &input,
                                                  std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	if (input.inputs.size() > 1) {
		throw InvalidInputException("EnableLogging: expected 0 or 1 parameter");
	}

	auto result = std::make_unique<EnableLoggingBindData>();

	bool storage_isset = false;

	for (const auto &param : input.named_parameters) {
		auto &key = param.first;
		if (key == "level") {
			if (param.second.IsNull()) {
				throw InvalidInputException("EnableLogging: level cannot be NULL");
			}
			result->config.level = EnumFromString<LogLevel>(param.second.ToString());
		} else if (key == "storage") {
			storage_isset = true;
			result->config.storage = param.second.ToString();
		} else if (key == "storage_config") {
			if (param.second.type().id() != LogicalTypeId::STRUCT) {
				throw InvalidInputException("EnableLogging: storage_config must be a struct");
			}
			auto &children = StructValue::GetChildren(param.second);
			for (idx_t i = 0; i < children.size(); i++) {
				result->storage_config[StructType::GetChildName(param.second.type(), i).GetIdentifierName()] =
				    children[i];
			}
		} else if (key == "storage_path") {
			result->storage_config["path"] = param.second;
		} else if (key == "storage_normalize") {
			result->storage_config["normalize"] = param.second;
		} else if (key == "storage_buffer_size") {
			result->storage_config["buffer_size"] = param.second;
		} else {
			throw InvalidInputException("EnableLogging: unknown named parameter: %s", param.first.c_str());
		}
	}
	for (const auto &[option, value] : result->storage_config) {
		if (value.IsNull() && !absl::EqualsIgnoreCase(option, "path")) {
			throw InvalidInputException("EnableLogging: storage option '%s' cannot be NULL", option);
		}
	}

	// If the user didn't explicitly set storage=, infer it. A 'path' in storage_config (provided
	// either via storage_path= or storage_config={path:...}) implies file storage. Otherwise
	// preserve the currently configured storage so logging_storage isn't silently reset.
	if (!storage_isset) {
		if (result->storage_config.find("path") != result->storage_config.end()) {
			result->config.storage = LogConfig::FILE_STORAGE_NAME;
		} else {
			result->config.storage = context.db->GetLogManager().GetConfig().storage;
		}
	}

	// File logging requires a path. Reject switching to file storage without one before mutating any
	// state, so the active storage is preserved instead of becoming a path-less storage that throws
	// on every later flush (end-of-query and shutdown included).
	if (absl::AsciiStrToLower(result->config.storage) == LogConfig::FILE_STORAGE_NAME) {
		auto current_storage = absl::AsciiStrToLower(context.db->GetLogManager().GetConfig().storage);
		auto path_entry = result->storage_config.find("path");
		bool has_usable_path = path_entry != result->storage_config.end() && !path_entry->second.IsNull() &&
		                       !path_entry->second.ToString().empty();
		if (has_usable_path) {
			FileLogStorage::VerifyPath(path_entry->second.ToString());
		}
		// Already-active file storage keeps its existing path; only guard a fresh switch.
		if (current_storage != LogConfig::FILE_STORAGE_NAME) {
			if (!has_usable_path) {
				throw InvalidInputException(
				    "Cannot enable 'file' log storage without a valid path. Provide one via storage_path, "
				    "e.g. CALL enable_logging(storage='file', storage_path='mylog.csv');");
			}
		}
	}

	// Process positional params
	if (!input.inputs.empty()) {
		if (input.inputs[0].IsNull()) {
			throw InvalidInputException("EnableLogging: the log type cannot be NULL");
		}
		if (input.inputs[0].type() == LogicalType::VARCHAR) {
			result->log_types_to_set.push_back(input.inputs[0].GetValue<std::string>());
		} else if (input.inputs[0].type() == LogicalType::LIST(LogicalType::VARCHAR)) {
			for (const auto &child : ListValue::GetChildren(input.inputs[0])) {
				result->log_types_to_set.push_back(child.GetValue<std::string>());
			}
		} else {
			throw BinderException("Unexpected type positional parameter to enable_logging");
		}
	}

	return_types.emplace_back(LogicalType::BOOLEAN);
	names.emplace_back("Success");

	return std::move(result);
}

//! Reset the logmanager to the defaults
static void DisableLogging(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	context.db->GetLogManager().SetEnableLogging(false);
}

//! Truncate the current log storage
static void TruncateLogs(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	context.db->GetLogManager().TruncateLogStorage();
}

static std::unique_ptr<FunctionData> BindDisableLogging(ClientContext &context, TableFunctionBindInput &input,
                                                   std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	return_types.emplace_back(LogicalType::BOOLEAN);
	names.emplace_back("Success");

	return std::make_unique<EnableLoggingBindData>();
}

static std::unique_ptr<FunctionData> BindTruncateLogs(ClientContext &context, TableFunctionBindInput &input,
                                                 std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	return_types.emplace_back(LogicalType::BOOLEAN);
	names.emplace_back("Success");

	return std::make_unique<EnableLoggingBindData>();
}

void EnableLoggingFun::RegisterFunction(BuiltinFunctions &set) {
	auto enable_fun = TableFunction("enable_logging", {}, EnableLogging, BindEnableLogging, nullptr, nullptr);

	enable_fun.GetSignature()
	    .AddArgs("args", LogicalType::ANY)
	    .AddKeywordOnly("level", LogicalType::VARCHAR, Value("INFO"))
	    .WithTypedKwargs("options", [](TypedKwargs &options) {
		    options.Add("storage", LogicalType::VARCHAR)
		        .Add("storage_config", LogicalType::ANY)
		        // forwarded to the storage_config struct as syntactic sugar
		        .Add("storage_path", LogicalType::VARCHAR)
		        .Add("storage_normalize", LogicalType::BOOLEAN)
		        .Add("storage_buffer_size", LogicalType::UBIGINT);
	    });

	enable_fun.required_capability = RoleCapability::Superuser;
	set.AddFunction(enable_fun);

	auto disable_fun = TableFunction("disable_logging", {}, DisableLogging, BindDisableLogging, nullptr, nullptr);
	disable_fun.required_capability = RoleCapability::Superuser;
	set.AddFunction(disable_fun);

	auto truncate_fun =
	    TableFunction(Identifier("truncate_sdb_logs"), {}, TruncateLogs, BindTruncateLogs, nullptr, nullptr);
	truncate_fun.required_capability = RoleCapability::Superuser;
	set.AddFunction(truncate_fun);
}

} // namespace duckdb
