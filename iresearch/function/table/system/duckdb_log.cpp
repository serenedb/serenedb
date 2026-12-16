#include "iresearch/function/table/system_functions.hpp"

#include "iresearch/main/client_context.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/parser_options.hpp"
#include "iresearch/logging/log_manager.hpp"
#include "iresearch/logging/log_storage.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"

#include <absl/strings/str_cat.h>
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

struct DuckDBLogData : public GlobalTableFunctionState {
	explicit DuckDBLogData(std::shared_ptr<LogStorage> log_storage_p) : log_storage(std::move(log_storage_p)) {
		scan_state = log_storage->CreateScanState(LoggingTargetTable::LOG_ENTRIES);
		log_storage->InitializeScan(*scan_state);
		total_rows = log_storage->GetScanRowCount(LoggingTargetTable::LOG_ENTRIES);
	}
	DuckDBLogData() : log_storage(nullptr) {
	}

	//! The log storage we are scanning
	std::shared_ptr<LogStorage> log_storage;
	std::unique_ptr<LogStorageScanState> scan_state;
	//! The number of log entries when the scan started, if known (for progress)
	optional_idx total_rows;
	std::atomic<idx_t> scanned_rows {0};
};

static std::unique_ptr<FunctionData> DuckDBLogBind(ClientContext &context, TableFunctionBindInput &input,
                                              std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	names.emplace_back("context_id");
	return_types.emplace_back(LogicalType::UBIGINT);

	names.emplace_back("timestamp");
	return_types.emplace_back(LogicalType::TIMESTAMP_TZ);

	names.emplace_back("type");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("log_level");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("message");
	return_types.emplace_back(LogicalType::VARCHAR);

	return nullptr;
}

std::unique_ptr<GlobalTableFunctionState> DuckDBLogInit(ClientContext &context, TableFunctionInitInput &input) {
	if (LogManager::Get(context).CanScan(LoggingTargetTable::LOG_ENTRIES)) {
		return std::make_unique<DuckDBLogData>(LogManager::Get(context).GetLogStorage());
	}
	return std::make_unique<DuckDBLogData>();
}

void DuckDBLogFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.global_state->Cast<DuckDBLogData>();
	if (data.log_storage) {
		data.log_storage->Scan(*data.scan_state, output);
		data.scanned_rows.fetch_add(output.size(), std::memory_order_relaxed);
	}
}

static double DuckDBLogProgress(ClientContext &context, const FunctionData *bind_data,
                                const GlobalTableFunctionState *global_state) {
	auto &data = global_state->Cast<DuckDBLogData>();
	if (!data.log_storage) {
		return 100.0;
	}
	if (!data.total_rows.IsValid()) {
		return -1;
	}
	auto total_rows = data.total_rows.GetIndex();
	if (total_rows == 0) {
		return 100.0;
	}
	// log entries that are added while scanning are not part of the total
	return MinValue<double>(100.0 * static_cast<double>(data.scanned_rows) / static_cast<double>(total_rows), 100.0);
}

std::unique_ptr<TableRef> DuckDBLogBindReplace(ClientContext &context, TableFunctionBindInput &input) {
	auto log_storage = LogManager::Get(context).GetLogStorage();

	bool denormalized_table = false;
	auto denormalized_table_setting = input.named_parameters.find("denormalized_table");
	if (denormalized_table_setting != input.named_parameters.end()) {
		if (denormalized_table_setting->second.IsNull()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED), ERR_MSG("denormalized_table cannot be NULL"));
		}
		denormalized_table = denormalized_table_setting->second.GetValue<bool>();
	}

	// Without join contexts we simply scan the LOG_ENTRIES tables
	if (!denormalized_table) {
		auto res = log_storage->BindReplace(context, input, LoggingTargetTable::LOG_ENTRIES);
		return res;
	}

	// If the storage can bind replace for LoggingTargetTable::ALL_LOGS, we use that since that will be most efficient
	auto all_log_scan = log_storage->BindReplace(context, input, LoggingTargetTable::ALL_LOGS);
	if (all_log_scan) {
		return all_log_scan;
	}

	// We cannot scan ALL_LOGS but denormalized_table was requested: we need to inject the join between LOG_ENTRIES and
	// LOG_CONTEXTS
	auto &config = DBConfig::GetConfig(context);
	auto sub_query_string =
	    absl::StrCat("SELECT l.context_id, scope, connection_id, transaction_id, query_id, thread_id, "
	                 "timestamp, type, log_level, message"
	                 " FROM (SELECT row_number() OVER () AS rowid, * FROM ",
	                 config.SystemObjectName("logs"), "()) as l JOIN ", config.SystemObjectName("log_contexts"),
	                 "() as c ON l.context_id=c.context_id order by timestamp, l.rowid;");
	Parser parser(context);
	parser.ParseQuery(sub_query_string);
	auto select_stmt = irs::utils::downCast<SelectStatement>(std::move(parser.statements[0]));

	return std::make_unique<SubqueryRef>(std::move(select_stmt));
}

void DuckDBLogFun::RegisterFunction(BuiltinFunctions &set) {
	TableFunction logs_fun(set.SystemObjectName("logs"), {}, DuckDBLogFunction, DuckDBLogBind, DuckDBLogInit);
	logs_fun.bind_replace = DuckDBLogBindReplace;
	logs_fun.table_scan_progress = DuckDBLogProgress;
	logs_fun.GetSignature().WithTypedKwargs(
	    "options", [](TypedKwargs &options) { options.Add("denormalized_table", LogicalType::BOOLEAN); });
	logs_fun.required_capability = RoleCapability::Superuser;
	set.AddFunction(logs_fun);
}

} // namespace duckdb
