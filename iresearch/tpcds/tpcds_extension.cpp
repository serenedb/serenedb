#include "iresearch/function/table_function.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/catalog/catalog_entry_retriever.hpp"
#include "iresearch/catalog/catalog_search_path.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/storage/statistics/node_statistics.hpp"
#include "dsdgen/dsdgen.hpp"
#include "iresearch/duckdb.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/builtins.hpp"

#include <atomic>
#include <optional>

namespace duckdb {

struct DSDGenFunctionData : public TableFunctionData {
	DSDGenFunctionData() {
	}

	double sf = 0;
	Identifier catalog = INVALID_CATALOG;
	std::vector<Identifier> schema;
	std::string suffix;
	bool overwrite = false;
	bool keys = false;
	uint32_t children = 1;
	std::optional<uint32_t> step;
};

struct DSDGenGlobalState : public GlobalTableFunctionState {
	bool schema_created = false;
	std::atomic<bool> finished {false};
	// Progress polling can run while dsdgen is being resumed by the table function.
	mutable absl::Mutex generator_lock;
	std::unique_ptr<tpcds::DSDGenGenerator> generator;
};

class DSDGenYieldTask : public AsyncTask {
public:
	void Execute() override {
	}
};

static AsyncResult DSDGenYield() {
	std::vector<std::unique_ptr<AsyncTask>> tasks;
	tasks.push_back(std::make_unique<DSDGenYieldTask>());
	return AsyncResult(std::move(tasks));
}

static std::unique_ptr<FunctionData> DsdgenBind(ClientContext &context, TableFunctionBindInput &input,
                                           std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	auto result = std::make_unique<DSDGenFunctionData>();

	const auto current_catalog = DatabaseManager::GetDefaultDatabase(context);
	const auto current_schema = ClientData::Get(context).catalog_search_path->GetResolvedDefault().GetSchema();
	result->catalog = current_catalog;
	result->schema = {current_schema};
	const std::string *schema_arg = nullptr;

	for (auto &kv : input.named_parameters) {
		if (kv.second.IsNull()) {
			throw BinderException("Cannot use NULL as function argument");
		}
		if (kv.first == "sf") {
			result->sf = kv.second.GetValue<double>();
		} else if (kv.first == "catalog") {
			result->catalog = Identifier(StringValue::Get(kv.second));
		} else if (kv.first == "schema") {
			schema_arg = &StringValue::Get(kv.second);
		} else if (kv.first == "suffix") {
			result->suffix = StringValue::Get(kv.second);
		} else if (kv.first == "overwrite") {
			result->overwrite = kv.second.GetValue<bool>();
		} else if (kv.first == "keys") {
			result->keys = kv.second.GetValue<bool>();
		} else if (kv.first == "children") {
			result->children = UIntegerValue::Get(kv.second);
		} else if (kv.first == "step") {
			result->step = UIntegerValue::Get(kv.second);
		}
	}
	tpcds::DSDGenWrapper::ValidateSteps(result->children, result->step);
	if (schema_arg) {
		CatalogEntryRetriever own_retriever(context);
		auto &retriever = input.binder ? input.binder->EntryRetriever() : own_retriever;
		result->schema = retriever.ResolveSchema(AclMode::Create, result->catalog, *schema_arg).GetSchemaPath();
	}
	if (input.binder) {
		auto &catalog = Catalog::GetCatalog(context, result->catalog);
		auto &properties = input.binder->GetStatementProperties();
		DatabaseModificationType modification;
		modification |= DatabaseModificationType::CREATE_CATALOG_ENTRY;
		modification |= DatabaseModificationType::INSERT_DATA;
		properties.RegisterDBModify(catalog, context, modification);
	}
	return_types.emplace_back(LogicalType::BOOLEAN);
	names.emplace_back("Success");
	return std::move(result);
}

std::unique_ptr<GlobalTableFunctionState> DsdgenInit(ClientContext &context, TableFunctionInitInput &input) {
	return std::make_unique<DSDGenGlobalState>();
}

static void DsdgenFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.bind_data->Cast<DSDGenFunctionData>();
	auto &state = data_p.global_state->Cast<DSDGenGlobalState>();
	if (state.finished.load()) {
		data_p.async_result = AsyncResultType::FINISHED;
		return;
	}
	if (!state.schema_created) {
		if (!data.step || *data.step < data.children) {
			tpcds::DSDGenWrapper::CreateTPCDSSchema(context, data.catalog, data.schema, data.suffix, data.keys,
			                                        data.overwrite, static_cast<bool>(data.step));
		}
		auto generator = tpcds::CreateDSDGenGenerator(context, data.sf, data.catalog, data.schema, data.suffix,
		                                              data.children, data.step);
		{
			absl::MutexLock guard(state.generator_lock);
			state.generator = std::move(generator);
		}
		state.schema_created = true;
	}

	while (true) {
		bool finished = false;
		bool can_yield = false;
		{
			absl::MutexLock guard(state.generator_lock);
			finished = !state.generator || state.generator->GenerateNext();
			can_yield = state.generator && state.generator->CanYield();
		}
		if (finished) {
			state.finished.store(true);
			data_p.async_result = AsyncResultType::FINISHED;
			return;
		}
		if (data_p.results_execution_mode == AsyncResultsExecutionMode::TASK_EXECUTOR && can_yield) {
			data_p.async_result = DSDGenYield();
			return;
		}
	}
}

static double DsdgenProgress(ClientContext &context, const FunctionData *bind_data,
                             const GlobalTableFunctionState *global_state) {
	if (!global_state) {
		return 0.0;
	}
	auto &state = global_state->Cast<DSDGenGlobalState>();
	{
		absl::MutexLock guard(state.generator_lock);
		if (state.generator) {
			return state.generator->Progress();
		}
	}
	return state.finished.load() ? 100.0 : 0.0;
}

static std::unique_ptr<NodeStatistics> DsdgenCardinality(ClientContext &, const FunctionData *) {
	// The result is a single status row, but the side-effecting scan does the real work.
	return std::make_unique<NodeStatistics>(1000);
}

struct TPCDSData : public GlobalTableFunctionState {
	TPCDSData() : offset(0) {
	}
	idx_t offset;
};

std::unique_ptr<GlobalTableFunctionState> TPCDSInit(ClientContext &context, TableFunctionInitInput &input) {
	auto result = std::make_unique<TPCDSData>();
	return std::move(result);
}

struct TPCDSQueriesBindData : public TableFunctionData {
	//! Without a scale factor the stored queries are returned unchanged
	bool has_sf = false;
	double sf = 1;

	std::string GetQuery(int query) const {
		return has_sf ? tpcds::DSDGenWrapper::GetQuery(query, sf) : tpcds::DSDGenWrapper::GetQuery(query);
	}
};

//! The scale factor is either the positional argument or the named "sf" parameter
static void BindQueryScaleFactor(TableFunctionBindInput &input, const char *function_name,
                                 TPCDSQueriesBindData &bind_data) {
	Value sf;
	if (!input.inputs.empty()) {
		sf = input.inputs[0];
		bind_data.has_sf = true;
	}
	auto entry = input.named_parameters.find("sf");
	if (entry != input.named_parameters.end()) {
		if (bind_data.has_sf) {
			throw BinderException("%s: the scale factor can be given as a positional argument or as \"sf\", not both",
			                      function_name);
		}
		sf = entry->second;
		bind_data.has_sf = true;
	}
	if (!bind_data.has_sf) {
		return;
	}
	if (sf.IsNull()) {
		throw BinderException("%s: cannot use NULL as scale factor", function_name);
	}
	bind_data.sf = sf.GetValue<double>();
}

static std::unique_ptr<FunctionData> TPCDSQueryBind(ClientContext &context, TableFunctionBindInput &input,
                                                       std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	auto result = std::make_unique<TPCDSQueriesBindData>();
	BindQueryScaleFactor(input, "tpcds_queries", *result);

	names.emplace_back("query_nr");
	return_types.emplace_back(LogicalType::INTEGER);

	names.emplace_back("query");
	return_types.emplace_back(LogicalType::VARCHAR);

	return std::move(result);
}

static void TPCDSQueryFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &bind_data = data_p.bind_data->Cast<TPCDSQueriesBindData>();
	auto &data = data_p.global_state->Cast<TPCDSData>();
	idx_t tpcds_queries = tpcds::DSDGenWrapper::QueriesCount();
	if (data.offset >= tpcds_queries) {
		// finished returning values
		return;
	}
	idx_t chunk_count = 0;

	// query_nr, INTEGER
	auto &query_nr = output.data[0];
	// query, VARCHAR
	auto &query_col = output.data[1];

	while (data.offset < tpcds_queries && chunk_count < STANDARD_VECTOR_SIZE) {
		auto query = bind_data.GetQuery(data.offset + 1);
		query_nr.Append(Value::INTEGER((int32_t)data.offset + 1));
		query_col.Append(Value(query));
		data.offset++;
		chunk_count++;
	}
}

static std::unique_ptr<FunctionData> TPCDSQueryAnswerBind(ClientContext &context, TableFunctionBindInput &input,
                                                             std::vector<LogicalType> &return_types,
                                                             std::vector<Identifier> &names) {
	names.emplace_back("query_nr");
	return_types.emplace_back(LogicalType::INTEGER);

	names.emplace_back("scale_factor");
	return_types.emplace_back(LogicalType::DOUBLE);

	names.emplace_back("answer");
	return_types.emplace_back(LogicalType::VARCHAR);

	return nullptr;
}

static void TPCDSQueryAnswerFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.global_state->Cast<TPCDSData>();
	idx_t tpcds_queries = tpcds::DSDGenWrapper::QueriesCount();
	std::vector<double> scale_factors {0.01, 1};
	idx_t total_answers = tpcds_queries * scale_factors.size();
	if (data.offset >= total_answers) {
		// finished returning values
		return;
	}
	idx_t chunk_count = 0;

	// query_nr, INTEGER
	auto &query_nr = output.data[0];
	// scale_factor, DOUBLE
	auto &scale_factor = output.data[1];
	// answer, VARCHAR
	auto &answer_col = output.data[2];

	while (data.offset < total_answers && chunk_count < STANDARD_VECTOR_SIZE) {
		idx_t cur_query = data.offset % tpcds_queries;
		idx_t cur_sf = data.offset / tpcds_queries;
		auto answer = tpcds::DSDGenWrapper::GetAnswer(scale_factors[cur_sf], cur_query + 1);
		query_nr.Append(Value::INTEGER((int32_t)cur_query + 1));
		scale_factor.Append(Value::DOUBLE(scale_factors[cur_sf]));
		answer_col.Append(Value(answer));
		data.offset++;
		chunk_count++;
	}
}

static std::string PragmaTpcdsQuery(ClientContext &context, const FunctionParameters &parameters) {
	if (parameters.values[0].IsNull()) {
		throw InvalidInputException("Cannot use NULL as argument for the TPC-DS query number");
	}
	auto index = parameters.values[0].GetValue<int32_t>();
	auto sf_entry = parameters.named_parameters.find("sf");
	if (sf_entry == parameters.named_parameters.end()) {
		return tpcds::DSDGenWrapper::GetQuery(index);
	}
	if (sf_entry->second.IsNull()) {
		throw InvalidInputException("Cannot use NULL as scale factor for the TPC-DS query");
	}
	return tpcds::DSDGenWrapper::GetQuery(index, sf_entry->second.GetValue<double>());
}

void RegisterTpcds(BuiltinFunctions &loader) {
	TableFunction dsdgen_func("dsdgen", {}, DsdgenFunction, DsdgenBind, DsdgenInit);
	dsdgen_func.GetSignature().WithTypedKwargs("options", [](TypedKwargs &options) {
		options.Add("sf", LogicalType::DOUBLE)
		    .Add("overwrite", LogicalType::BOOLEAN)
		    .Add("keys", LogicalType::BOOLEAN)
		    .Add("catalog", LogicalType::VARCHAR)
		    .Add("schema", LogicalType::VARCHAR)
		    .Add("suffix", LogicalType::VARCHAR)
		    .Add("children", LogicalType::UINTEGER)
		    .Add("step", LogicalType::UINTEGER);
	});
	dsdgen_func.call_return_type = StatementReturnType::NOTHING;
	dsdgen_func.table_scan_progress = DsdgenProgress;
	dsdgen_func.cardinality = DsdgenCardinality;
	dsdgen_func.required_capability = RoleCapability::Superuser;

	loader.AddFunction(dsdgen_func);

	// create the TPCDS pragma that allows us to run the query
	auto tpcds_func = PragmaFunction::PragmaCall(
	    "tpcds", PragmaTpcdsQuery, FunctionSignature().AddPositionalOnly("query_nr", LogicalType::BIGINT));
	tpcds_func.GetSignature().WithTypedKwargs("options",
	                                          [](TypedKwargs &options) { options.Add("sf", LogicalType::DOUBLE); });
	loader.AddFunction(tpcds_func);

	// create the TPCDS_QUERIES function that returns the queries, optionally parameterized for a scale factor
	TableFunctionSet tpcds_queries_set("tpcds_queries");
	for (auto &arguments : std::vector<std::vector<LogicalType>> {{}, {LogicalType::DOUBLE}}) {
		TableFunction tpcds_query_func(arguments, TPCDSQueryFunction, TPCDSQueryBind, TPCDSInit);
		tpcds_query_func.GetSignature().WithTypedKwargs(
		    "options", [](TypedKwargs &options) { options.Add("sf", LogicalType::DOUBLE); });
		tpcds_queries_set.AddFunction(tpcds_query_func);
	}
	loader.AddFunction(tpcds_queries_set);

	// create the TPCDS_ANSWERS that returns the query result
	TableFunction tpcds_query_answer_func("tpcds_answers", {}, TPCDSQueryAnswerFunction, TPCDSQueryAnswerBind,
	                                      TPCDSInit);

	loader.AddFunction(tpcds_query_answer_func);
}

} // namespace duckdb
