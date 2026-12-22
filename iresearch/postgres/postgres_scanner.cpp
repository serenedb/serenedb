#include <absl/base/internal/endian.h>

#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/duckdb.hpp"
#include "iresearch/main/client_context.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/function/built_in_functions.hpp"
#include <memory>
#include "iresearch/common/helper.hpp"
#include "iresearch/parser/parsed_data/create_table_function_info.hpp"

#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/pg/catalog/builtin_types.hpp"

#include "iresearch/postgres/postgres_oauth.hpp"
#include "iresearch/postgres/postgres_filter_pushdown.hpp"
#include "iresearch/postgres/postgres_scanner.hpp"
#include "iresearch/postgres/postgres_result.hpp"
#include "iresearch/postgres/postgres_binary_reader.hpp"
#include "iresearch/postgres/storage/postgres_catalog.hpp"
#include "iresearch/postgres/storage/postgres_transaction.hpp"
#include "iresearch/postgres/storage/postgres_table_set.hpp"

namespace duckdb {

static constexpr uint32_t POSTGRES_TID_MAX = 4294967295;

struct PostgresGlobalState;

struct PostgresLookupState {
	std::unique_ptr<PostgresRowDecoder> decoder;
	std::unique_ptr<PostgresPadding> padding;
	std::vector<idx_t> selected;
	std::unique_ptr<PostgresResult> result;
	idx_t row = 0;
	std::unique_ptr<PostgresKeyArrays> keys;
	//! Keys in the in-flight request; dedups result ordinals so a duplicate
	//! remote row cannot claim a second survivor slot.
	idx_t key_count = 0;
	std::vector<bool> seen;
};

struct PostgresLocalState : public LocalTableFunctionState {
	bool done = false;
	bool exec = false;
	bool no_connection = false;
	std::string sql;
	std::vector<column_t> column_ids;
	TableFilterSet *filters;
	std::string col_names;
	PostgresConnection connection;
	idx_t batch_idx = 0;
	PostgresPoolConnection pool_connection;
	std::unique_ptr<PostgresResultReader> reader;

	void ScanChunk(ClientContext &context, const PostgresBindData &bind_data, PostgresGlobalState &gstate,
	               DataChunk &output);
};

struct PostgresGlobalState : public GlobalTableFunctionState {
	explicit PostgresGlobalState(idx_t max_threads) : page_idx(0), batch_idx(0), max_threads(max_threads) {
	}

	mutable absl::Mutex lock;
	idx_t page_idx;
	idx_t batch_idx;
	idx_t max_threads;
	std::unique_ptr<ColumnDataCollection> collection;
	ColumnDataScanState scan_state;
	bool used_main_thread = false;
	std::string snapshot;

	PostgresConnection &GetConnection();
	void SetConnection(PostgresConnection connection);
	void SetConnection(std::shared_ptr<OwnedPostgresConnection> connection);

	bool TryOpenNewConnection(ClientContext &context, PostgresLocalState &lstate, const PostgresBindData &bind_data);
	idx_t MaxThreads() const override {
		return max_threads;
	}

	PostgresPoolConnection lookup_pool_connection;
	PostgresLookupState lookup;

private:
	PostgresConnection connection;
};

static void PostgresGetSnapshot(ClientContext &context, const PostgresBindData &bind_data,
                                PostgresGlobalState &gstate) {
	// by default disable snapshotting
	gstate.snapshot.clear();
	if (gstate.max_threads <= 1) {
		return;
	}
	// SET TRANSACTION SNAPSHOT requires REPEATABLE READ or SERIALIZABLE
	if (!bind_data.catalog_name.empty()) {
		auto attached_catalog = PostgresCatalog::Lookup(context, bind_data.catalog_name);
		auto &pg_catalog = attached_catalog.Get<PostgresCatalog>();
		if (pg_catalog.isolation_level == PostgresIsolationLevel::READ_COMMITTED) {
			return;
		}
	}
	// reader threads can use the same snapshot
	auto &con = gstate.GetConnection();
	// snapshot export works on replicas since PostgreSQL 10 and on RDS/Aurora, so no recovery check is needed
	auto result = con.TryQuery(context, "SELECT pg_export_snapshot()");
	if (result) {
		gstate.snapshot = result->GetString(0, 0);
	}
}

void PostgresScanFunction::PrepareBind(PostgresVersion version, ClientContext &context, PostgresBindData &bind_data,
                                       int64_t approx_num_pages, optional_ptr<PostgresCatalog> pg_catalog) {
	// resolve the protocol before any decision that depends on it (ctid scan, max threads)
	// note that bind_data.use_text_protocol holds the value of the pg_use_text_protocol setting here
	if (pg_catalog) {
		// for an attached database the mode set at ATTACH time decides
		bind_data.use_text_protocol = pg_catalog->UseTextProtocol(bind_data.use_text_protocol);
	} else if (version.type_v == PostgresInstanceType::REDSHIFT) {
		// no attached database (postgres_scan over a dsn) - Redshift does not support the binary COPY protocol
		bind_data.use_text_protocol = true;
	}
	Value pages_per_task;
	if (context.TryGetCurrentSetting("pg_pages_per_task", pages_per_task)) {
		bind_data.pages_per_task = UBigIntValue::Get(pages_per_task);
		if (bind_data.pages_per_task == 0) {
			bind_data.pages_per_task = PostgresBindData::DEFAULT_PAGES_PER_TASK;
		}
	}
	bool use_ctid_scan = true;
	Value pg_use_ctid_scan;
	if (context.TryGetCurrentSetting("pg_use_ctid_scan", pg_use_ctid_scan)) {
		use_ctid_scan = BooleanValue::Get(pg_use_ctid_scan);
	}
	if (bind_data.use_text_protocol) {
		// ctid scan is only supported for binary copy
		use_ctid_scan = false;
	}

	if (version.major_v < 14) {
		// Disable parallel CTID scan on older Postgres versions since it is not efficient
		// see https://github.com/duckdb/postgres_scanner/issues/186
		use_ctid_scan = false;
	}
	if (approx_num_pages < 0) {
		// negative relpages (e.g. partitioned tables) cannot use ctid scan
		use_ctid_scan = false;
	}
	if (!use_ctid_scan) {
		approx_num_pages = 0;
	}
	bind_data.SetTablePages(static_cast<idx_t>(approx_num_pages));
}

PostgresBindData::PostgresBindData(ClientContext &context) {
	Value text_protocol;
	if (context.TryGetCurrentSetting("pg_use_text_protocol", text_protocol)) {
		if (BooleanValue::Get(text_protocol)) {
			use_text_protocol = true;
		}
	}
}

void PostgresBindData::SetTablePages(idx_t approx_num_pages) {
	this->pages_approx = approx_num_pages;
	if (!read_only || use_text_protocol) {
		max_threads = 1;
	} else {
		max_threads = std::max<idx_t>(pages_approx / pages_per_task, 1);
	}
}

PostgresConnection &PostgresGlobalState::GetConnection() {
	return connection;
}

void PostgresGlobalState::SetConnection(PostgresConnection connection) {
	this->connection = std::move(connection);
}

void PostgresGlobalState::SetConnection(std::shared_ptr<OwnedPostgresConnection> connection) {
	this->connection = PostgresConnection(std::move(connection));
}

static std::unique_ptr<FunctionData> PostgresBind(ClientContext &context, TableFunctionBindInput &input,
                                             std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	auto bind_data = std::make_unique<PostgresBindData>(context);

	bind_data->dsn = input.inputs[0].GetValue<std::string>();
	bind_data->schema_name = input.inputs[1].GetValue<std::string>();
	bind_data->table_name = input.inputs[2].GetValue<std::string>();
	bind_data->attach_path = bind_data->dsn;

	auto con = PostgresConnection::Open(bind_data->dsn, bind_data->attach_path);
	auto version = con.GetPostgresVersion(context);
	// query the table schema so we can interpret the bits in the pages
	auto info = PostgresTableSet::GetTableInfo(context, con, bind_data->schema_name, bind_data->table_name);

	bind_data->postgres_types = info->postgres_types;
	irs::containers::ReserveMore(names, info->create_info->columns.LogicalColumnCount());
	irs::containers::ReserveMore(return_types, info->create_info->columns.LogicalColumnCount());
	for (auto &col : info->create_info->columns.Logical()) {
		names.push_back(col.GetName());
		return_types.push_back(col.GetType());
	}
	bind_data->names = info->postgres_names;
	bind_data->types = return_types;
	bind_data->can_use_main_thread = true;
	bind_data->requires_materialization = false;

	PostgresScanFunction::PrepareBind(version, context, *bind_data, info->approx_num_pages, nullptr);
	return std::move(bind_data);
}

static std::string TableName(const PostgresBindData &bind_data) {
	return absl::StrCat(PostgresUtils::WriteIdentifier(bind_data.schema_name), ".",
	                    PostgresUtils::WriteIdentifier(bind_data.table_name));
}

static std::string ColumnToSQL(const PostgresBindData &bind_data, column_t column_id) {
	auto &name = bind_data.names[column_id];
	return absl::StrCat(PostgresUtils::WriteIdentifier(name),
	                    PostgresUtils::VarcharCast(bind_data.types[column_id], bind_data.postgres_types[column_id],
	                                               bind_data.table_name, name));
}

static void PostgresInitInternal(ClientContext &context, const PostgresBindData *bind_data_p,
                                 PostgresLocalState &lstate, idx_t task_min, idx_t task_max) {
	D_ASSERT(bind_data_p);
	D_ASSERT(task_min <= task_max);

	auto bind_data = (const PostgresBindData *)bind_data_p;

	const auto col_names = absl::StrJoin(lstate.column_ids, ", ", [&](std::string *out, column_t column_id) {
		if (column_id == COLUMN_IDENTIFIER_ROW_ID) {
			if (bind_data->table_name.empty()) {
				// count(*) over postgres_query: no base table to take a ctid from.
				out->append("NULL");
			} else {
				// A named base table: the duckdb rowid IS the postgres ctid
				// (page<<16 | tuple). Emit it whenever the rowid is projected --
				// e.g. a view-backed inverted index keying its lookup on ctid --
				// not only on the update/delete row-identity path (emit_ctid).
				out->append("ctid");
			}
		} else {
			out->append(ColumnToSQL(*bind_data, column_id));
		}
	});

	std::string filter_string = PostgresFilterPushdown::TransformFilters(*bind_data, lstate.column_ids, lstate.filters);

	std::string filter;

	lstate.exec = false;
	lstate.done = false;
	if (bind_data->pages_approx > 0) {
		filter = absl::StrCat("WHERE ctid BETWEEN '(", task_min, ",0)'::tid AND '(", task_max, ",0)'::tid");
	}
	if (!filter_string.empty()) {
		absl::StrAppend(&filter, filter.empty() ? "WHERE " : " AND ", filter_string);
	}
	const bool binary = !bind_data->use_text_protocol && bind_data->params.Empty() && !bind_data->plain_query;
	std::string query;
	if (bind_data->table_name.empty()) {
		D_ASSERT(!bind_data->sql.empty());
		query = absl::StrCat(binary ? "COPY (" : "", "SELECT ", col_names, " FROM (", bind_data->sql,
		                     ") AS __unnamed_subquery ", filter);

	} else {
		query = absl::StrCat(binary ? "COPY (" : "", "SELECT ", col_names, " FROM ", TableName(*bind_data), " ", filter);
	}
	const auto &order_by = bind_data->order_by_and_limit_bind_data.order_by_clause;
	absl::StrAppend(&query, order_by, order_by.empty() ? "" : " NULLS LAST",
	                bind_data->order_by_and_limit_bind_data.limit_clause,
	                binary ? R"() TO STDOUT (FORMAT "binary");)" : ";");
	lstate.sql = std::move(query);
}

static idx_t PostgresMaxThreads(ClientContext &context, const FunctionData *bind_data_p) {
	D_ASSERT(bind_data_p);
	auto &bind_data = bind_data_p->Cast<PostgresBindData>();
	if (bind_data.requires_materialization) {
		return 1;
	}
	return bind_data.max_threads;
}

static std::unique_ptr<LocalTableFunctionState> GetLocalState(ClientContext &context, TableFunctionInitInput &input,
                                                         PostgresGlobalState &gstate);

static void PostgresScanConnect(ClientContext &context, PostgresConnection &conn, std::string_view snapshot,
                                AccessMode access_mode, PostgresIsolationLevel isolation_level) {
	conn.Execute(context, PostgresTransaction::GetBeginTransactionQuery(isolation_level, access_mode));
	if (!snapshot.empty()) {
		D_ASSERT(isolation_level != PostgresIsolationLevel::READ_COMMITTED);
		conn.Query(context, absl::StrCat("SET TRANSACTION SNAPSHOT '", snapshot, "'"));
	}
	Value statement_timeout;
	if (context.TryGetCurrentSetting("pg_statement_timeout_millis", statement_timeout) && !statement_timeout.IsNull()) {
		conn.Execute(context, absl::StrCat("SET statement_timeout=", UIntegerValue::Get(statement_timeout)));
	}
	Value idle_timeout;
	if (context.TryGetCurrentSetting("pg_idle_in_transaction_timeout_millis", idle_timeout) && !idle_timeout.IsNull()) {
		conn.Execute(context,
		             absl::StrCat("SET idle_in_transaction_session_timeout=", UIntegerValue::Get(idle_timeout)));
	}
}

static std::unique_ptr<GlobalTableFunctionState> PostgresInitGlobalState(ClientContext &context,
                                                                    TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->Cast<PostgresBindData>();
	auto result = std::make_unique<PostgresGlobalState>(PostgresMaxThreads(context, input.bind_data.get()));
	optional_ptr<PostgresCatalog> pg_catalog = nullptr;
	dbconnector::attached::AttachedCatalog attached_catalog;
	if (!bind_data.catalog_name.empty()) {
		attached_catalog = PostgresCatalog::Lookup(context, bind_data.catalog_name);
		pg_catalog = &attached_catalog.Get<PostgresCatalog>();
	}

	if (bind_data.command_only) {
		// A command (no result columns). Execute it here — at execution time, so EXPLAIN does not
		// fire it — and hand back a rowcount result through the materialized-collection
		// fast path (PostgresScan returns gstate.collection directly, and GetLocalState short-circuits
		// when a collection is present, so no postgres scan connection is opened).
		D_ASSERT(pg_catalog);
		auto &transaction = Transaction::Get(context, *pg_catalog).Cast<PostgresTransaction>();
		std::unique_ptr<PostgresResult> pg_res;
		if (bind_data.use_transaction) {
			pg_res = transaction.Query(bind_data.sql, bind_data.params);
		} else {
			pg_res = transaction.QueryWithoutTransaction(bind_data.sql, bind_data.params);
		}
		std::vector<LogicalType> rowcount_types {LogicalType::BIGINT};
		auto materialized = std::make_unique<ColumnDataCollection>(Allocator::Get(context), rowcount_types);
		DataChunk rowcount_chunk;
		rowcount_chunk.Initialize(Allocator::Get(context), rowcount_types);
		rowcount_chunk.SetChildCardinality(1);
		int64_t *vec_data = FlatVector::GetDataMutable<int64_t>(rowcount_chunk.data[0]);
		vec_data[0] = pg_res->AffectedRows();
		ColumnDataAppendState append_state;
		materialized->InitializeAppend(append_state);
		materialized->Append(append_state, rowcount_chunk);
		result->collection = std::move(materialized);
		result->collection->InitializeScan(result->scan_state);
		return std::move(result);
	}
	if (bind_data.lookup) {
		if (pg_catalog) {
			{
				auto oauth_token_holder = SetThreadLocalOAuthTokenFromSessionOption(context);
				result->lookup_pool_connection = pg_catalog->GetConnectionPool().ForceAcquire();
			}
			result->SetConnection(result->lookup_pool_connection.GetConnection().GetConnection());
		} else {
			result->SetConnection(PostgresConnection::Open(bind_data.dsn, bind_data.attach_path));
		}
		return std::move(result);
	}

	if (pg_catalog) {
		auto &transaction = Transaction::Get(context, *pg_catalog).Cast<PostgresTransaction>();
		auto &con =
		    bind_data.use_transaction ? transaction.GetConnection() : transaction.GetConnectionWithoutTransaction();
		result->SetConnection(con.GetConnection());
	} else {
		auto con = PostgresConnection::Open(bind_data.dsn, bind_data.attach_path);
		if (bind_data.use_transaction) {
			PostgresScanConnect(context, con, {}, AccessMode::READ_ONLY, PostgresIsolationLevel::REPEATABLE_READ);
		}
		result->SetConnection(std::move(con));
	}
	if (bind_data.requires_materialization) {
		// if requires_materialization is enabled we scan and materialize the table in its entirety up-front
		std::vector<LogicalType> types;
		types.reserve(input.column_ids.size());
		for (auto column_id : input.column_ids) {
			types.push_back(column_id == COLUMN_IDENTIFIER_ROW_ID ? LogicalType::BIGINT : bind_data.types[column_id]);
		}
		auto materialized = std::make_unique<ColumnDataCollection>(Allocator::Get(context), types);
		DataChunk scan_chunk;
		scan_chunk.Initialize(Allocator::Get(context), types);

		auto local_state = GetLocalState(context, input, *result);
		auto &lstate = local_state->Cast<PostgresLocalState>();
		ColumnDataAppendState append_state;
		materialized->InitializeAppend(append_state);
		while (true) {
			scan_chunk.Reset();
			lstate.ScanChunk(context, bind_data, *result, scan_chunk);
			if (scan_chunk.size() == 0) {
				break;
			}
			materialized->Append(append_state, scan_chunk);
		}
		result->collection = std::move(materialized);
		result->collection->InitializeScan(result->scan_state);
	} else {
		// we create a transaction here, and get the snapshot id to enable transaction-safe parallelism
		PostgresGetSnapshot(context, bind_data, *result);
	}
	return std::move(result);
}

static bool PostgresParallelStateNext(ClientContext &context, const FunctionData *bind_data_p,
                                      PostgresLocalState &lstate, PostgresGlobalState &gstate) {
	D_ASSERT(bind_data_p);
	auto bind_data = (const PostgresBindData *)bind_data_p;

	absl::MutexLock parallel_lock(gstate.lock);
	lstate.batch_idx = gstate.batch_idx++;
	if (gstate.page_idx < bind_data->pages_approx) {
		auto page_max = gstate.page_idx + bind_data->pages_per_task;
		if (page_max >= bind_data->pages_approx || page_max > POSTGRES_TID_MAX) {
			// the relpages entry is not the real max, so make the last task bigger
			page_max = POSTGRES_TID_MAX;
		}

		PostgresInitInternal(context, bind_data, lstate, gstate.page_idx, page_max);
		gstate.page_idx = page_max;
		return true;
	}
	lstate.done = true;
	return false;
}

bool PostgresGlobalState::TryOpenNewConnection(ClientContext &context, PostgresLocalState &lstate,
                                               const PostgresBindData &bind_data) {
	optional_ptr<PostgresCatalog> pg_catalog = nullptr;
	dbconnector::attached::AttachedCatalog attached_catalog;
	if (!bind_data.catalog_name.empty()) {
		attached_catalog = PostgresCatalog::Lookup(context, bind_data.catalog_name);
		pg_catalog = &attached_catalog.Get<PostgresCatalog>();
	}
	{
		absl::MutexLock parallel_lock(lock);
		if (!used_main_thread) {
			if (bind_data.can_use_main_thread) {
				lstate.connection = PostgresConnection(GetConnection().GetConnection());
			} else {
				// we cannot use the main thread but we haven't initiated ANY scan yet
				// we HAVE to open a new connection
				{
					auto oauth_token_holder = SetThreadLocalOAuthTokenFromSessionOption(context);
					lstate.pool_connection = pg_catalog->GetConnectionPool().ForceAcquire();
				}
				lstate.connection = PostgresConnection(lstate.pool_connection.GetConnection().GetConnection());
				// unlike the main-thread connection this one is not in a transaction yet, so we pin it to
				// the snapshot to prevent reads at its own instant
				PostgresScanConnect(context, lstate.connection, snapshot, pg_catalog->access_mode,
				                    pg_catalog->isolation_level);
			}
			used_main_thread = true;
			return true;
		}
	}

	if (pg_catalog) {
		{
			auto oauth_token_holder = SetThreadLocalOAuthTokenFromSessionOption(context);
			if (!pg_catalog->GetConnectionPool().TryGetConnection(lstate.pool_connection)) {
				return false;
			}
		}
		lstate.connection = PostgresConnection(lstate.pool_connection.GetConnection().GetConnection());
		PostgresScanConnect(context, lstate.connection, snapshot, pg_catalog->access_mode, pg_catalog->isolation_level);
	} else {
		lstate.connection = PostgresConnection::Open(bind_data.dsn, bind_data.attach_path);
		PostgresScanConnect(context, lstate.connection, snapshot, AccessMode::READ_ONLY,
		                    PostgresIsolationLevel::REPEATABLE_READ);
	}
	return true;
}

static std::unique_ptr<LocalTableFunctionState> GetLocalState(ClientContext &context, TableFunctionInitInput &input,
                                                         PostgresGlobalState &gstate) {
	auto &bind_data = (PostgresBindData &)*input.bind_data;

	auto local_state = std::make_unique<PostgresLocalState>();
	if (gstate.collection) {
		return std::move(local_state);
	}
	local_state->column_ids = input.column_ids;

	local_state->filters = input.filters.get();
	if (!gstate.TryOpenNewConnection(context, *local_state, bind_data)) {
		// if the connection pool is exhausted we bail-out
		local_state->no_connection = true;
		return std::move(local_state);
	}
	if (bind_data.pages_approx == 0 || bind_data.requires_materialization) {
		PostgresInitInternal(context, &bind_data, *local_state, 0, POSTGRES_TID_MAX);
		absl::MutexLock parallel_lock(gstate.lock);
		gstate.page_idx = POSTGRES_TID_MAX;
	} else if (!PostgresParallelStateNext(context, input.bind_data.get(), *local_state, gstate)) {
		local_state->done = true;
	}
	return std::move(local_state);
}

static std::unique_ptr<LocalTableFunctionState> PostgresInitLocalState(ExecutionContext &context,
                                                                  TableFunctionInitInput &input,
                                                                  GlobalTableFunctionState *global_state) {
	auto &gstate = global_state->Cast<PostgresGlobalState>();
	return GetLocalState(context.client, input, gstate);
}

void PostgresLocalState::ScanChunk(ClientContext &context, const PostgresBindData &bind_data,
                                   PostgresGlobalState &gstate, DataChunk &output) {
	idx_t output_offset = 0;
	if (!reader) {
		if (bind_data.params.Empty() && !bind_data.use_text_protocol && !bind_data.plain_query) {
			reader = std::make_unique<PostgresBinaryReader>(context, connection, column_ids, bind_data, output.GetTypes());
		} else {
			const auto text = bind_data.params.Empty() && bind_data.use_text_protocol;
			reader = std::make_unique<PostgresRowsReader>(context, connection, column_ids, bind_data, output.GetTypes(),
			                                       text ? irs::pg::VarFormat::Text : irs::pg::VarFormat::Binary);
		}
	}
	while (true) {
		if (done && !PostgresParallelStateNext(context, &bind_data, *this, gstate)) {
			no_connection = true;
			return;
		}
		if (!exec) {
			reader->BeginCopy(context, sql);
			exec = true;
		}
		auto read_result = reader->Read(output);
		if (read_result == PostgresReadResult::FINISHED) {
			done = true;
			continue;
		}
		if (output.size() == STANDARD_VECTOR_SIZE) {
			return;
		}
	}
}

static OperatorResultType PostgresLookupRows(ClientContext &context, const PostgresBindData &bind_data,
                                             irs::pg::Connection &conn, PostgresLookupState &state, DataChunk &keys,
                                             std::span<idx_t> survivors, DataChunk &output) {
	// A live result means this call continues draining the request the
	// previous call started (duckdb re-invokes with the same input chunk after
	// HAVE_MORE_OUTPUT); otherwise the keys begin a new remote request.
	if (!state.result) {
		const idx_t key_count = keys.ColumnCount();
		if (key_count != bind_data.lookup_param_types.size()) {
			throw BinderException("postgres_lookup expected %llu key columns, got %llu",
			                      bind_data.lookup_param_types.size(), key_count);
		}
		if (!state.keys) {
			std::vector<Oid> elements;
			elements.reserve(key_count);
			for (const auto type : bind_data.lookup_param_types) {
				const auto *array = irs::pg::FindBaseType(type);
				elements.push_back(array ? static_cast<Oid>(array->elem) : 0);
			}
			state.keys = std::make_unique<PostgresKeyArrays>(context, keys.GetTypes(), elements);
		}
		const auto params = state.keys->Encode(keys);
		auto start = std::chrono::steady_clock::now();
		state.result = std::make_unique<PostgresResult>();
		const bool executed = conn.Execute(bind_data.sql, params.Bind(), 1, state.result->result);
		PostgresConnection::LogQuery(context, bind_data.sql, start);
		if (!executed || !state.result->result.HasRows()) {
			state.result.reset();
			throw IOException("Failed to execute lookup statement \"%s\": %s", bind_data.sql, conn.ErrorText());
		}
		state.row = 0;
		state.key_count = keys.size();
		state.seen.assign(keys.size(), false);
	}
	auto &res = state.result->result;
	const auto total = static_cast<idx_t>(res.Rows());
	const auto nfields = res.Columns();
	// Result column 0 is the 1-based ordinal of the requested key: consumed per
	// row (it feeds pk_survivors), never emitted, so the output carries result
	// columns [1, nfields).
	if (nfields - 1 != output.ColumnCount()) {
		throw BinderException("postgres_lookup returned %llu columns, output expects %llu", nfields - 1,
		                      output.ColumnCount());
	}
	if (!state.decoder) {
		state.decoder = std::make_unique<PostgresRowDecoder>(
		    context, std::vector<LogicalType>(bind_data.types.begin() + 1, bind_data.types.begin() + nfields),
		    irs::pg::VarFormat::Binary, bind_data.type_config);
		std::vector<const PostgresType *> types;
		types.reserve(nfields - 1);
		for (idx_t c = 1; c < nfields; c++) {
			types.push_back(c < bind_data.postgres_types.size() ? &bind_data.postgres_types[c] : nullptr);
		}
		state.padding = std::make_unique<PostgresPadding>(std::move(types));
	}
	const idx_t at = output.size();
	idx_t dst = at;
	state.selected.clear();
	while (state.row < total && dst < STANDARD_VECTOR_SIZE) {
		const auto row = state.row++;
		if (res.IsNull(row, 0)) {
			continue;
		}
		const auto ordinal = res.Value(row, 0);
		if (ordinal.size() != sizeof(uint64_t)) {
			throw BinderException("postgres_lookup expects a bigint first result column");
		}
		const auto ord = static_cast<int64_t>(absl::big_endian::Load64(ordinal.data()));
		if (ord < 1 || static_cast<idx_t>(ord) > state.key_count || state.seen[ord - 1]) {
			continue;
		}
		state.seen[ord - 1] = true;
		survivors[dst] = static_cast<idx_t>(ord) - 1;
		state.selected.push_back(row);
		dst++;
	}
	state.decoder->Decode(
	    res, 1, state.selected.size(), [&](idx_t i) { return state.selected[i]; }, output, at);
	state.padding->Trim(output, at, dst);
	output.SetCardinalityUnsafe(dst);
	if (state.row < total) {
		return OperatorResultType::HAVE_MORE_OUTPUT;
	}
	state.result.reset();
	return OperatorResultType::NEED_MORE_INPUT;
}

OperatorResultType PostgresLookupScan(ExecutionContext &context, TableFunctionInput &data, DataChunk &keys,
                                      DataChunk &output) {
	auto &gstate = data.global_state->Cast<PostgresGlobalState>();
	return PostgresLookupRows(context.client, data.bind_data->Cast<PostgresBindData>(),
	                          gstate.GetConnection().GetConn(), gstate.lookup, keys, data.pk_survivors, output);
}

struct PostgresTableLookupGlobalState : public GlobalTableFunctionState {
	idx_t MaxThreads() const override {
		return max_threads;
	}

	std::string columns;
	std::vector<LogicalType> types;
	std::vector<const PostgresType *> postgres_types;
	std::vector<column_t> key;
	bool shares_snapshot = false;
	idx_t max_threads = 1;
	absl::Mutex lock;
	bool used_main_connection = false;
};

struct PostgresTableLookupLocalState : public LocalTableFunctionState {
	PostgresPoolConnection pool_connection;
	PostgresConnection connection;
	std::unique_ptr<PostgresKeyArrays> keys;
	std::string sql;
	std::unique_ptr<PostgresRowDecoder> decoder;
	std::unique_ptr<PostgresPadding> padding;
	std::vector<idx_t> rows;
	std::vector<bool> seen;
};

static std::unique_ptr<GlobalTableFunctionState> PostgresTableLookupInitGlobal(ClientContext &context,
                                                                          TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->Cast<PostgresBindData>();
	auto result = std::make_unique<PostgresTableLookupGlobalState>();
	const auto columns = input.OutputColumns();
	result->types.reserve(columns.size());
	result->postgres_types.reserve(columns.size());
	for (auto &column : columns) {
		const auto column_id = column.GetPrimaryIndex();
		result->types.push_back(bind_data.types[column_id]);
		result->postgres_types.push_back(&bind_data.postgres_types[column_id]);
		absl::StrAppend(&result->columns, ", t.", ColumnToSQL(bind_data, column_id));
	}
	result->shares_snapshot = input.lookup_key.empty();
	result->key = result->shares_snapshot ? std::vector<column_t> {COLUMN_IDENTIFIER_ROW_ID} : input.lookup_key;
	result->max_threads = TaskScheduler::GetScheduler(context).NumberOfThreads();
	return std::move(result);
}

static std::unique_ptr<LocalTableFunctionState>
PostgresTableLookupInitLocal(ExecutionContext &context, TableFunctionInitInput &input,
                             GlobalTableFunctionState *gstate_p) {
	auto &bind_data = input.bind_data->Cast<PostgresBindData>();
	auto &gstate = gstate_p->Cast<PostgresTableLookupGlobalState>();
	auto attached_catalog = PostgresCatalog::Lookup(context.client, bind_data.catalog_name);
	auto &pg_catalog = attached_catalog.Get<PostgresCatalog>();
	auto result = std::make_unique<PostgresTableLookupLocalState>();
	result->decoder = std::make_unique<PostgresRowDecoder>(context.client, gstate.types, irs::pg::VarFormat::Binary,
	                                                  bind_data.type_config);
	result->padding = std::make_unique<PostgresPadding>(gstate.postgres_types);
	optional_ptr<PostgresTransaction> transaction;
	if (gstate.shares_snapshot) {
		transaction = Transaction::Get(context.client, pg_catalog).Cast<PostgresTransaction>();
		absl::MutexLock guard(gstate.lock);
		if (!gstate.used_main_connection) {
			gstate.used_main_connection = true;
			result->connection = PostgresConnection(transaction->GetConnection().GetConnection());
			return std::move(result);
		}
	}
	{
		auto oauth_token_holder = SetThreadLocalOAuthTokenFromSessionOption(context.client);
		result->pool_connection = pg_catalog.GetConnectionPool().ForceAcquire();
	}
	result->connection = PostgresConnection(result->pool_connection.GetConnection().GetConnection());
	if (transaction) {
		PostgresScanConnect(context.client, result->connection, transaction->GetExportedSnapshot(),
		                    AccessMode::READ_ONLY, transaction->GetIsolationLevel());
	}
	return std::move(result);
}

static void PrepareTableLookup(ClientContext &context, const PostgresBindData &bind_data,
                               const PostgresTableLookupGlobalState &gstate, PostgresTableLookupLocalState &lstate,
                               const DataChunk &keys) {
	const auto count = gstate.key.size();
	std::vector<Oid> types;
	types.reserve(count);
	for (const auto column : gstate.key) {
		types.push_back(column == COLUMN_IDENTIFIER_ROW_ID
		                    ? static_cast<Oid>(irs::pg::kTid)
		                    : static_cast<Oid>(bind_data.postgres_types[column].oid));
	}
	lstate.keys = std::make_unique<PostgresKeyArrays>(context, keys.GetTypes(), types);
	std::string arrays;
	std::string names;
	std::string condition;
	for (idx_t k = 0; k < count; k++) {
		const auto column = gstate.key[k];
		const bool row_id = column == COLUMN_IDENTIFIER_ROW_ID;
		absl::StrAppend(&arrays, k == 0 ? "$" : ", $", k + 1);
		absl::StrAppend(&names, "k", k, ", ");
		absl::StrAppend(&condition, k == 0 ? "t." : " AND t.",
		                row_id ? "ctid" : PostgresUtils::WriteIdentifier(bind_data.names[column]));
		if (lstate.keys->Element(k) == types[k]) {
			absl::StrAppend(&condition, " = u.k", k);
		} else if (const auto &type = bind_data.postgres_types[column].sql_name; !type.empty()) {
			absl::StrAppend(&condition, " = u.k", k, "::", type);
		} else {
			absl::StrAppend(&condition, "::text = u.k", k);
		}
	}
	lstate.sql = absl::StrCat("SELECT u.ord", gstate.columns, " FROM unnest(", arrays, ") WITH ORDINALITY u(", names,
	                          "ord) JOIN ", TableName(bind_data), " AS t ON ", condition);
}

[[noreturn]] static void ThrowUnknownKey() {
	throw IOException("Failed to look up rows in Postgres: a row belongs to none of the keys");
}

static OperatorResultType PostgresTableLookup(ExecutionContext &context, TableFunctionInput &data, DataChunk &input,
                                              DataChunk &output) {
	auto &gstate = data.global_state->Cast<PostgresTableLookupGlobalState>();
	auto &lstate = data.local_state->Cast<PostgresTableLookupLocalState>();
	if (!lstate.keys) {
		PrepareTableLookup(context.client, data.bind_data->Cast<PostgresBindData>(), gstate, lstate, input);
	}
	const auto response = lstate.connection.Query(context.client, lstate.sql, lstate.keys->Encode(input), 1);
	const auto &result = response->result;
	const auto count = input.size();
	lstate.rows.clear();
	lstate.seen.assign(count, false);
	for (idx_t row = 0; row < result.Rows(); row++) {
		const auto ordinal = result.Value(row, 0);
		const auto key = ordinal.size() == sizeof(uint64_t) ? absl::big_endian::Load64(ordinal.data()) - 1 : count;
		if (key >= count) [[unlikely]] {
			ThrowUnknownKey();
		}
		if (lstate.seen[key]) {
			continue;
		}
		lstate.seen[key] = true;
		data.pk_survivors[lstate.rows.size()] = key;
		lstate.rows.push_back(row);
	}
	const auto found = lstate.rows.size();
	lstate.decoder->Decode(
	    result, 1, found, [&](idx_t i) { return lstate.rows[i]; }, output, 0);
	lstate.padding->Trim(output, 0, found);
	output.SetCardinalityUnsafe(found);
	return OperatorResultType::NEED_MORE_INPUT;
}

static bool IsRemote(PostgresRemoteMode mode, PostgresConnection &connection) {
	if (mode != PostgresRemoteMode::AUTO) {
		return mode == PostgresRemoteMode::REMOTE;
	}
	const std::string_view address = connection.GetConn().PeerAddress();
	return !address.empty() && !address.starts_with("127.") && address != "::1";
}

static bool PostgresScanSupportsLookup(ClientContext &context, const LogicalGet &get, TableFunctionLookupInfo &info) {
	auto &bind_data = get.bind_data->Cast<PostgresBindData>();
	info.row_storage = true;
	info.row_id_names = {"ctid"};
	info.applies_limit = !bind_data.order_by_and_limit_bind_data.limit_clause.empty();
	if (bind_data.catalog_name.empty() || bind_data.table_name.empty() || !bind_data.sql.empty() ||
	    !bind_data.read_only || bind_data.use_text_protocol || info.applies_limit) {
		return false;
	}
	auto attached_catalog = PostgresCatalog::Lookup(context, bind_data.catalog_name);
	auto &pg_catalog = attached_catalog.Get<PostgresCatalog>();
	auto &transaction = Transaction::Get(context, pg_catalog).Cast<PostgresTransaction>();
	if (transaction.GetIsolationLevel() == PostgresIsolationLevel::READ_COMMITTED) {
		return false;
	}
	auto relation = transaction.Query(
	    absl::StrCat("SELECT relkind IN ('r', 'm') AND NOT relhassubclass FROM pg_class WHERE oid = ",
	                 PostgresUtils::WriteLiteral(TableName(bind_data)), "::regclass"));
	if (!relation->GetBool(0, 0)) {
		return false;
	}
	info.remote = IsRemote(pg_catalog.remote_mode, transaction.GetConnection());
	return true;
}

static std::vector<column_t> PostgresScanGetRowIdColumns(ClientContext &, optional_ptr<FunctionData>) {
	return {COLUMN_IDENTIFIER_ROW_ID};
}

static TableFunction PostgresScanGetLookupFunction(ClientContext &, const LogicalGet &) {
	TableFunction lookup;
	lookup.init_global = PostgresTableLookupInitGlobal;
	lookup.init_local = PostgresTableLookupInitLocal;
	lookup.in_out_function = PostgresTableLookup;
	return lookup;
}

static void PostgresScan(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind_data = data.bind_data->Cast<PostgresBindData>();
	auto &gstate = data.global_state->Cast<PostgresGlobalState>();

	if (gstate.collection) {
		bool scan_happened = gstate.collection->Scan(gstate.scan_state, output);
		if (!scan_happened) {
			output.SetChildCardinality(0);
		}
		return;
	}
	auto &local_state = data.local_state->Cast<PostgresLocalState>();
	if (local_state.no_connection) {
		// Release the PostgreSQL connection early so it is not held
		// idle during post-scan processing (joins, aggregations, etc.)
		local_state.reader.reset();
		local_state.connection = PostgresConnection();
		local_state.pool_connection = PostgresPoolConnection();
		return;
	}
	local_state.ScanChunk(context, bind_data, gstate, output);
}

static OperatorPartitionData PostgresGetPartitionData(ClientContext &context, TableFunctionGetPartitionInput &input) {
	if (input.partition_info.RequiresPartitionColumns()) {
		throw InternalException("PostgresScan::GetPartitionData: partition columns not supported");
	}
	auto &bind_data = input.bind_data->Cast<PostgresBindData>();
	auto &local_state = input.local_state->Cast<PostgresLocalState>();
	return OperatorPartitionData(local_state.batch_idx);
}

static InsertionOrderPreservingMap<std::string> PostgresScanToString(TableFunctionToStringInput &input) {
	D_ASSERT(input.bind_data);
	InsertionOrderPreservingMap<std::string> result;
	auto &bind_data = input.bind_data->Cast<PostgresBindData>();
	result["Table"] = bind_data.table_name;
	return result;
}

std::unique_ptr<NodeStatistics> PostgresScanCardinality(ClientContext &context, const FunctionData *bind_data_p) {
	auto &bind_data = bind_data_p->Cast<PostgresBindData>();
	// see https://www.postgresql.org/docs/current/storage-page-layout.html
	// pages are 8KB
	// every page has ~24 bytes of overhead
	constexpr static idx_t PAGE_METADATA_SIZE = 23;
	constexpr static idx_t POSTGRES_PAGE_SIZE = 8192 - PAGE_METADATA_SIZE;
	// every row has ~23 bytes of overhead in the header
	constexpr static idx_t ROW_META_DATA_SIZE = 23;
	// for simplicity we assume every column is 8 bytes on average
	auto row_size = ROW_META_DATA_SIZE + bind_data.types.size() * 8;
	auto rows_per_page = std::max<idx_t>(1, POSTGRES_PAGE_SIZE / row_size);
	auto estimated_cardinality = bind_data.pages_approx * rows_per_page;
	return std::make_unique<NodeStatistics>(estimated_cardinality);
}

double PostgresScanProgress(ClientContext &context, const FunctionData *bind_data_p,
                            const GlobalTableFunctionState *global_state) {
	auto &bind_data = bind_data_p->Cast<PostgresBindData>();
	auto &gstate = global_state->Cast<PostgresGlobalState>();

	absl::MutexLock parallel_lock(gstate.lock);
	double progress = 100 * double(gstate.page_idx) / double(bind_data.pages_approx);
	return std::min<double>(progress, 100);
}

static void PostgresScanSerialize(Serializer &serializer, const optional_ptr<FunctionData> bind_data_p,
                                  const BoundTableFunction &function) {
	throw NotImplementedException("PostgresScanSerialize");
}

static std::unique_ptr<FunctionData> PostgresScanDeserialize(Deserializer &deserializer, BoundTableFunction &function) {
	throw NotImplementedException("PostgresScanDeserialize");
}

static BindInfo PostgresGetBindInfo(const optional_ptr<FunctionData> bind_data_p) {
	auto &bdata = bind_data_p->Cast<PostgresBindData>();
	BindInfo info(ScanType::EXTERNAL);
	std::shared_ptr<ClientContext> ctx = bdata.context_ptr.lock();
	if (ctx) { // cannot fail in known scenarios
		auto attached_table = PostgresTableEntry::Lookup(*ctx, bdata.qualified_table_name);
		info.table = attached_table.Get<PostgresTableEntry>();
	}
	return info;
}

PostgresScanFunction::PostgresScanFunction()
    : TableFunction("postgres_scan",
                    FunctionSignature()
                        .AddPositionalOnly("dsn", LogicalType::VARCHAR)
                        .AddPositionalOnly("schema_name", LogicalType::VARCHAR)
                        .AddPositionalOnly("table_name", LogicalType::VARCHAR),
                    PostgresScan, PostgresBind, PostgresInitGlobalState, PostgresInitLocalState) {
	required_capability = RoleCapability::Superuser;
	to_string = PostgresScanToString;
	serialize = PostgresScanSerialize;
	deserialize = PostgresScanDeserialize;
	get_partition_data = PostgresGetPartitionData;
	cardinality = PostgresScanCardinality;
	table_scan_progress = PostgresScanProgress;
	get_bind_info = PostgresGetBindInfo;
	get_row_id_columns = PostgresScanGetRowIdColumns;
	supports_lookup = PostgresScanSupportsLookup;
	get_lookup_function = PostgresScanGetLookupFunction;
	projection_pushdown = true;
	global_initialization = TableFunctionInitialization::INITIALIZE_ON_SCHEDULE;
}

PostgresScanFunctionFilterPushdown::PostgresScanFunctionFilterPushdown()
    : TableFunction("postgres_scan_pushdown",
                    FunctionSignature()
                        .AddPositionalOnly("dsn", LogicalType::VARCHAR)
                        .AddPositionalOnly("schema_name", LogicalType::VARCHAR)
                        .AddPositionalOnly("table_name", LogicalType::VARCHAR),
                    PostgresScan, PostgresBind, PostgresInitGlobalState, PostgresInitLocalState) {
	required_capability = RoleCapability::Superuser;
	to_string = PostgresScanToString;
	serialize = PostgresScanSerialize;
	deserialize = PostgresScanDeserialize;
	get_partition_data = PostgresGetPartitionData;
	cardinality = PostgresScanCardinality;
	table_scan_progress = PostgresScanProgress;
	get_bind_info = PostgresGetBindInfo;
	get_row_id_columns = PostgresScanGetRowIdColumns;
	supports_lookup = PostgresScanSupportsLookup;
	get_lookup_function = PostgresScanGetLookupFunction;
	projection_pushdown = true;
	filter_pushdown = true;
	supports_pushdown_filter = PostgresFilterPushdown::SupportsPushdownFilter;
	global_initialization = TableFunctionInitialization::INITIALIZE_ON_SCHEDULE;
}

} // namespace duckdb
