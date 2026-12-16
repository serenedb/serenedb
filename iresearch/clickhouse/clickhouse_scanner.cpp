#include "iresearch/duckdb.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/common/helper.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/execution/expression_executor.hpp"

#include <atomic>

#include <clickhouse/client.h>
#include <clickhouse/block.h>
#include <clickhouse/columns/string.h>
#include <clickhouse/columns/numeric.h>
#include <clickhouse/columns/date.h>
#include <clickhouse/columns/decimal.h>
#include <clickhouse/columns/nullable.h>
#include <clickhouse/columns/uuid.h>
#include <clickhouse/exceptions.h>

#include <optional>

#include "iresearch/clickhouse/clickhouse_connection.hpp"
#include "iresearch/clickhouse/clickhouse_types.hpp"
#include "iresearch/clickhouse/clickhouse_filter_pushdown.hpp"
#include "iresearch/clickhouse/clickhouse_scanner.hpp"
#include "iresearch/clickhouse/storage/clickhouse_catalog.hpp"
#include "iresearch/clickhouse/storage/clickhouse_connection_pool.hpp"
#include "iresearch/clickhouse/storage/clickhouse_transaction.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Lookup keys: duckdb Vector -> native binary Block column
//===--------------------------------------------------------------------===//
namespace {

// One Nullable column of the `lookup` external table, straight from the key
// vector's data. The server joins/compares through the usual type-family
// supertypes.
clickhouse::ColumnRef BuildLookupColumn(Vector &vec, idx_t count) {
	UnifiedVectorFormat fmt;
	vec.ToUnifiedFormat(fmt);
	auto nulls = std::make_shared<clickhouse::ColumnUInt8>();
	for (idx_t i = 0; i < count; i++) {
		nulls->Append(fmt.validity.RowIsValid(fmt.sel->get_index(i)) ? 0 : 1);
	}
	auto wrap = [&](clickhouse::ColumnRef nested) -> clickhouse::ColumnRef {
		return std::make_shared<clickhouse::ColumnNullable>(std::move(nested), std::move(nulls));
	};
	auto valid = [&](idx_t i, idx_t &idx) {
		idx = fmt.sel->get_index(i);
		return fmt.validity.RowIsValid(idx);
	};
	const auto &type = vec.GetType();
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN: {
		auto col = std::make_shared<clickhouse::ColumnUInt8>();
		for (idx_t i = 0; i < count; i++) {
			idx_t idx;
			col->Append(valid(i, idx) && UnifiedVectorFormat::GetData<bool>(fmt)[idx] ? 1 : 0);
		}
		return wrap(std::move(col));
	}
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT: {
		auto col = std::make_shared<clickhouse::ColumnInt64>();
		for (idx_t i = 0; i < count; i++) {
			idx_t idx;
			if (!valid(i, idx)) {
				col->Append(0);
				continue;
			}
			switch (type.InternalType()) {
			case PhysicalType::INT8:
				col->Append(UnifiedVectorFormat::GetData<int8_t>(fmt)[idx]);
				break;
			case PhysicalType::INT16:
				col->Append(UnifiedVectorFormat::GetData<int16_t>(fmt)[idx]);
				break;
			case PhysicalType::INT32:
				col->Append(UnifiedVectorFormat::GetData<int32_t>(fmt)[idx]);
				break;
			default:
				col->Append(UnifiedVectorFormat::GetData<int64_t>(fmt)[idx]);
				break;
			}
		}
		return wrap(std::move(col));
	}
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT: {
		auto col = std::make_shared<clickhouse::ColumnUInt64>();
		for (idx_t i = 0; i < count; i++) {
			idx_t idx;
			if (!valid(i, idx)) {
				col->Append(0);
				continue;
			}
			switch (type.InternalType()) {
			case PhysicalType::UINT8:
				col->Append(UnifiedVectorFormat::GetData<uint8_t>(fmt)[idx]);
				break;
			case PhysicalType::UINT16:
				col->Append(UnifiedVectorFormat::GetData<uint16_t>(fmt)[idx]);
				break;
			case PhysicalType::UINT32:
				col->Append(UnifiedVectorFormat::GetData<uint32_t>(fmt)[idx]);
				break;
			default:
				col->Append(UnifiedVectorFormat::GetData<uint64_t>(fmt)[idx]);
				break;
			}
		}
		return wrap(std::move(col));
	}
	case LogicalTypeId::FLOAT: {
		auto col = std::make_shared<clickhouse::ColumnFloat32>();
		for (idx_t i = 0; i < count; i++) {
			idx_t idx;
			col->Append(valid(i, idx) ? UnifiedVectorFormat::GetData<float>(fmt)[idx] : 0.0f);
		}
		return wrap(std::move(col));
	}
	case LogicalTypeId::DOUBLE: {
		auto col = std::make_shared<clickhouse::ColumnFloat64>();
		for (idx_t i = 0; i < count; i++) {
			idx_t idx;
			col->Append(valid(i, idx) ? UnifiedVectorFormat::GetData<double>(fmt)[idx] : 0.0);
		}
		return wrap(std::move(col));
	}
	case LogicalTypeId::VARCHAR: {
		auto col = std::make_shared<clickhouse::ColumnString>();
		for (idx_t i = 0; i < count; i++) {
			idx_t idx;
			if (!valid(i, idx)) {
				col->Append(std::string_view());
				continue;
			}
			col->Append(UnifiedVectorFormat::GetData<string_t>(fmt)[idx].AsView());
		}
		return wrap(std::move(col));
	}
	case LogicalTypeId::DATE: {
		auto col = std::make_shared<clickhouse::ColumnDate32>();
		for (idx_t i = 0; i < count; i++) {
			idx_t idx;
			col->AppendRaw(valid(i, idx) ? UnifiedVectorFormat::GetData<date_t>(fmt)[idx].days : 0);
		}
		return wrap(std::move(col));
	}
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ: {
		auto col = std::make_shared<clickhouse::ColumnDateTime64>(6);
		for (idx_t i = 0; i < count; i++) {
			idx_t idx;
			col->Append(valid(i, idx) ? UnifiedVectorFormat::GetData<timestamp_t>(fmt)[idx].value : 0);
		}
		return wrap(std::move(col));
	}
	case LogicalTypeId::UUID: {
		auto col = std::make_shared<clickhouse::ColumnUUID>();
		for (idx_t i = 0; i < count; i++) {
			idx_t idx;
			if (!valid(i, idx)) {
				col->Append(clickhouse::UUID {0, 0});
				continue;
			}
			const auto h = UnifiedVectorFormat::GetData<hugeint_t>(fmt)[idx];
			col->Append(clickhouse::UUID {static_cast<uint64_t>(h.upper) ^ (uint64_t(1) << 63),
			                              static_cast<uint64_t>(h.lower)});
		}
		return wrap(std::move(col));
	}
	case LogicalTypeId::DECIMAL: {
		auto col =
		    std::make_shared<clickhouse::ColumnDecimal>(DecimalType::GetWidth(type), DecimalType::GetScale(type));
		for (idx_t i = 0; i < count; i++) {
			idx_t idx;
			if (!valid(i, idx)) {
				col->Append(clickhouse::Int128(0));
				continue;
			}
			switch (type.InternalType()) {
			case PhysicalType::INT16:
				col->Append(clickhouse::Int128(UnifiedVectorFormat::GetData<int16_t>(fmt)[idx]));
				break;
			case PhysicalType::INT32:
				col->Append(clickhouse::Int128(UnifiedVectorFormat::GetData<int32_t>(fmt)[idx]));
				break;
			case PhysicalType::INT64:
				col->Append(clickhouse::Int128(UnifiedVectorFormat::GetData<int64_t>(fmt)[idx]));
				break;
			default: {
				const auto value = UnifiedVectorFormat::GetData<hugeint_t>(fmt)[idx];
				col->Append(clickhouse::Bignum::MakeInt128(value.upper, value.lower));
				break;
			}
			}
		}
		return wrap(std::move(col));
	}
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("clickhouse lookup key column type ", type.ToString(), " is not supported"));
	}
}

} // namespace

std::unique_ptr<FunctionData> ClickHouseBindData::Copy() const {
	auto result = std::make_unique<ClickHouseBindData>();
	result->params = params;
	result->catalog_alias = catalog_alias;
	result->database = database;
	result->table = table;
	result->sql = sql;
	result->lookup = lookup;
	result->from_query = from_query;
	result->names = names;
	result->types = types;
	result->stringified = stringified;
	result->clickhouse_types = clickhouse_types;
	result->order_by_and_limit = order_by_and_limit;
	result->aggregate = aggregate;
	result->rowid_column = rowid_column;
	result->table_entry = table_entry;
	result->has_cardinality = has_cardinality;
	result->approx_row_count = approx_row_count;
	return std::move(result);
}

bool ClickHouseBindData::ColumnPushdownUnsafe(idx_t col) const {
	if (col < stringified.size() && stringified[col]) {
		return true;
	}
	const auto ch_type = col < clickhouse_types.size() ? clickhouse_types[col] : std::string_view {};
	return ClickHouseComparisonUnsafe(types[col], ch_type);
}

bool ClickHouseBindData::Equals(const FunctionData &other_p) const {
	auto &other = other_p.Cast<ClickHouseBindData>();
	return database == other.database && table == other.table && sql == other.sql && from_query == other.from_query &&
	       names == other.names && lookup == other.lookup;
}

struct ClickHouseGlobalState : public GlobalTableFunctionState {
	ClickHouseGlobalState() = default;
	~ClickHouseGlobalState() override {
		// The RAII PooledConnection returns to its pool only when the stream was
		// fully drained (done): an early abort (e.g. LIMIT) or a mid-scan error
		// leaves unread blocks on the wire, so those connections are invalidated
		// (dropped), never pooled. Ad-hoc scans hold a detached (pool-less)
		// connection that simply closes either way. A stream on the borrowed
		// transaction connection is drained instead -- the transaction keeps
		// using that connection after this scan.
		if (!done) {
			if (borrowed_tx) {
				try {
					while (borrowed_tx->GetConnection().NextBlock()) {
					}
				} catch (...) {
					borrowed_tx->InvalidateConnection();
				}
			} else {
				connection.Invalidate();
			}
		}
	}

	ClickHouseConnection &Conn() {
		return borrowed_tx ? borrowed_tx->GetConnection() : *connection.operator->();
	}

	//! Set when the scan rides the transaction's pooled connection
	//! (clickhouse_query bound through an attached-database alias).
	optional_ptr<ClickHouseTransaction> borrowed_tx;
	ClickHousePoolConnection connection;
	std::optional<clickhouse::Block> current_block;
	idx_t block_offset = 0;
	bool done = false;
	//! Server rows decoded so far, for table_scan_progress. Atomic: the progress
	//! callback is polled from a different thread than the one running the scan.
	std::atomic<idx_t> rows_seen {0};
	//! Conjunction of the table filters whose remote rendering is absent or wider than
	//! the filter itself (see TransformFilters). The optimizer erased them from the
	//! plan, so the scan re-applies them to every decoded chunk -- otherwise rows leak
	//! through unfiltered.
	std::unique_ptr<Expression> local_filter;
	std::unique_ptr<ExpressionExecutor> local_filter_executor;
	//! The remote SQL this scan streams, kept for error messages.
	std::string remote_sql;
	//! Keys in the in-flight lookup request; dedups result ordinals so a
	//! duplicate remote row cannot claim a second survivor slot.
	idx_t lookup_key_count = 0;
	std::vector<bool> lookup_seen;

	// One Select cursor (NextBlock) per scan; ClickHouse parallelises server-side.
	idx_t MaxThreads() const override {
		return 1;
	}
};

void ClickHouseDiscoverColumns(ClientContext &context, ClickHouseConnection &connection, const std::string &describe_sql,
                               std::vector<LogicalType> &return_types, std::vector<std::string> &names, bool binary_as_blob,
                               std::vector<bool> &stringified, std::vector<std::string> &clickhouse_types) {
	connection.BeginSelect(context, describe_sql);
	while (auto block = connection.NextBlock()) {
		idx_t name_idx = block->GetColumnCount();
		idx_t type_idx = block->GetColumnCount();
		for (idx_t c = 0; c < block->GetColumnCount(); c++) {
			if (block->GetColumnName(c) == "name") {
				name_idx = c;
			} else if (block->GetColumnName(c) == "type") {
				type_idx = c;
			}
		}
		if (name_idx == block->GetColumnCount() || type_idx == block->GetColumnCount()) {
			continue;
		}
		auto name_col = (*block)[name_idx]->As<clickhouse::ColumnString>();
		auto type_col = (*block)[type_idx]->As<clickhouse::ColumnString>();
		if (!name_col || !type_col) {
			continue;
		}
		for (idx_t row = 0; row < block->GetRowCount(); row++) {
			names.emplace_back(name_col->At(row));
			std::string col_type(type_col->At(row));
			LogicalType logical_type;
			bool needs_to_string = false;
			try {
				logical_type = ClickHouseTypeStringToLogicalType(col_type);
			} catch (const irs::SqlException &ex) {
				if (ex.Error().errcode != ERRCODE_FEATURE_NOT_SUPPORTED) {
					throw;
				}
				// A column type with no DuckDB mapping must not make the WHOLE table
				// unreadable: degrade this column to VARCHAR; the scan projects
				// toString(col) so the wire carries a plain String.
				logical_type = LogicalType::VARCHAR;
				needs_to_string = true;
			}
			// ch_binary_as_blob: read a top-level String / FixedString as BLOB (raw bytes)
			// rather than VARCHAR, so non-UTF-8 payloads survive intact.
			if (binary_as_blob && (col_type == "String" || col_type.rfind("FixedString(", 0) == 0)) {
				logical_type = LogicalType::BLOB;
			}
			stringified.push_back(needs_to_string);
			clickhouse_types.push_back(std::move(col_type));
			return_types.push_back(std::move(logical_type));
		}
	}
}

static std::unique_ptr<FunctionData> ClickHouseBind(ClientContext &context, TableFunctionBindInput &input,
                                               std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	std::vector<std::string> column_names;
	auto bind_data = std::make_unique<ClickHouseBindData>();

	auto connection_string = input.inputs[0].GetValue<std::string>();
	bind_data->params = ClickHouseConnectionParams::FromConnectionString(connection_string);
	bind_data->database = input.inputs[1].GetValue<std::string>();
	bind_data->table = input.inputs[2].GetValue<std::string>();

	auto describe_sql = absl::StrCat("DESCRIBE TABLE ", ClickHouseQuoteIdentifier(bind_data->database), ".",
	                                 ClickHouseQuoteIdentifier(bind_data->table));

	Value binary_setting;
	bool binary_as_blob =
	    context.TryGetCurrentSetting("ch_binary_as_blob", binary_setting) && BooleanValue::Get(binary_setting);
	try {
		auto connection = ClickHouseConnection::Open(bind_data->params);
		ClickHouseDiscoverColumns(context, connection, describe_sql, return_types, column_names, binary_as_blob,
		                          bind_data->stringified, bind_data->clickhouse_types);
		// Cardinality estimate for the optimizer, mirroring the catalog path
		// (clickhouse_table_entry): without it an ad-hoc clickhouse_scan reports ~1
		// row and joins plan badly. Stats-only -- a failure must never fail the bind.
		try {
			std::string count_sql = absl::StrCat(
			    "SELECT ifNull(total_rows, 0), total_rows IS NOT NULL FROM system.tables WHERE database = ",
			    ClickHouseStringLiteral(bind_data->database), " AND name = ", ClickHouseStringLiteral(bind_data->table));
			connection.Select(context, count_sql, [&](const clickhouse::Block &block) {
				if (block.GetColumnCount() < 2 || block.GetRowCount() == 0) {
					return;
				}
				auto n = block[0]->As<clickhouse::ColumnUInt64>();
				auto known = block[1]->As<clickhouse::ColumnUInt8>();
				if (n && known && known->At(0) != 0) {
					bind_data->approx_row_count = static_cast<idx_t>(n->At(0));
					bind_data->has_cardinality = true;
				}
			});
		} catch (...) {
			// No estimate; leave has_cardinality false.
		}
	} catch (const clickhouse::Error &e) {
		ClickHouseConnection::ThrowError("describing table", describe_sql, e);
	}

	for (auto &name : column_names) {
		names.emplace_back(name);
	}
	bind_data->names = std::move(column_names);
	bind_data->types = return_types;
	return std::move(bind_data);
}

static std::string BuildScanSQL(const ClickHouseBindData &bind_data, const std::vector<column_t> &column_ids,
                           optional_ptr<TableFilterSet> filters, bool filter_pushdown, std::vector<idx_t> &inexact_filters) {
	auto col_names = absl::StrJoin(column_ids, ", ", [&](std::string *out, column_t column_id) {
		if (column_id == COLUMN_IDENTIFIER_ROW_ID) {
			if (bind_data.rowid_column.empty()) {
				out->append("NULL");
			} else {
				absl::StrAppend(out, "toInt64(", ClickHouseQuoteIdentifier(bind_data.rowid_column), ")");
			}
		} else if (column_id < bind_data.stringified.size() && bind_data.stringified[column_id]) {
			// Unmapped column type surfaced as VARCHAR: project its text form so the
			// wire carries a plain String.
			absl::StrAppend(out, "toString(", ClickHouseQuoteIdentifier(bind_data.names[column_id]), ")");
		} else {
			absl::StrAppend(out, ClickHouseQuoteIdentifier(bind_data.names[column_id]));
		}
	});
	if (col_names.empty()) {
		col_names = "NULL";
	}

	std::string filter_string;
	if (filter_pushdown && filters) {
		filter_string = ClickHouseFilterPushdown::TransformFilters(column_ids, filters, bind_data, inexact_filters);
	}
	// WHERE only: ClickHouse's optimize_move_to_prewhere (on by default)
	// moves it to PREWHERE server-side on MergeTree (verified to yield the
	// identical Prewhere plan), and WHERE is legal on every engine whereas
	// PREWHERE is not.
	const std::string_view where = filter_string.empty() ? "" : " WHERE ";
	// ORDER BY / LIMIT clauses the optimizer proved safe to push (see
	// ClickHouseOptimizer; the folded plan node was removed).
	const auto &pushed = bind_data.order_by_and_limit;
	if (bind_data.from_query) {
		return absl::StrCat("SELECT ", col_names, " FROM (", bind_data.sql, ")", where, filter_string,
		                    pushed.order_by_clause, pushed.limit_clause);
	}
	return absl::StrCat("SELECT ", col_names, " FROM ", ClickHouseQuoteIdentifier(bind_data.database), ".",
	                    ClickHouseQuoteIdentifier(bind_data.table), where, filter_string, pushed.order_by_clause,
	                    pushed.limit_clause);
}

static std::unique_ptr<GlobalTableFunctionState>
ClickHouseInitGlobalStateInternal(ClientContext &context, TableFunctionInitInput &input, bool filter_pushdown) {
	auto &bind_data = input.bind_data->Cast<ClickHouseBindData>();
	auto result = std::make_unique<ClickHouseGlobalState>();

	std::vector<idx_t> inexact_filters;
	auto sql = BuildScanSQL(bind_data, input.column_ids, input.filters, filter_pushdown, inexact_filters);

	if (!inexact_filters.empty() && input.filters) {
		// Re-apply the filters the remote WHERE cannot express exactly. Each filter is
		// keyed by its projection position, which is also its column in the output chunk.
		std::vector<std::unique_ptr<Expression>> conjuncts;
		for (auto &entry : *input.filters) {
			auto proj_idx = entry.GetIndex();
			if (!absl::c_linear_search(inexact_filters, proj_idx)) {
				continue;
			}
			auto column_id = input.column_ids[proj_idx];
			auto column_type = column_id == COLUMN_IDENTIFIER_ROW_ID ? LogicalType::BIGINT : bind_data.types[column_id];
			BoundReferenceExpression column_ref(std::move(column_type), proj_idx);
			conjuncts.push_back(entry.Filter().ToExpression(column_ref));
		}
		if (conjuncts.size() == 1) {
			result->local_filter = std::move(conjuncts[0]);
		} else if (!conjuncts.empty()) {
			auto conjunction = std::make_unique<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND);
			conjunction->GetChildrenMutable() = std::move(conjuncts);
			result->local_filter = std::move(conjunction);
		}
		if (result->local_filter) {
			result->local_filter_executor = std::make_unique<ExpressionExecutor>(context, *result->local_filter);
		}
	}

	try {
		// A catalog-backed scan leases from that catalog's connection pool (its params
		// match bind_data.params); a clickhouse_query bound through an
		// attached-database alias rides the transaction's pooled connection
		// (like postgres_query); ad-hoc raw-connection-string
		// clickhouse_scan/clickhouse_query open a detached (pool-less) connection
		// that closes on release.
		if (bind_data.table_entry) {
			auto &catalog = bind_data.table_entry->catalog.Cast<ClickHouseCatalog>();
			result->connection = catalog.GetConnectionPool().GetConnection();
		} else if (!bind_data.catalog_alias.empty()) {
			auto db = DatabaseManager::Get(context).GetDatabase(context, Identifier(bind_data.catalog_alias));
			if (db && db->GetCatalog().GetCatalogType() == "clickhouse") {
				if (bind_data.lookup) {
					// The lookup gstate outlives the binding transaction (the caller
					// caches it for the scan's lifetime), so it pins its own pooled
					// connection instead of borrowing the transaction's.
					result->connection = db->GetCatalog().Cast<ClickHouseCatalog>().GetConnectionPool().GetConnection();
				} else {
					result->borrowed_tx = ClickHouseTransaction::Get(context, db->GetCatalog());
				}
			}
		}
		if (!result->borrowed_tx && !bind_data.table_entry && !result->connection) {
			result->connection = ClickHousePoolConnection(
			    nullptr, std::make_unique<ClickHouseConnection>(ClickHouseConnection::Open(bind_data.params)),
			    std::chrono::steady_clock::now());
		}
		if (bind_data.lookup) {
			result->done = true;
		} else {
			result->Conn().BeginSelect(context, ClickHouseConnection::MakeQuery(context, sql));
		}
	} catch (const clickhouse::Error &e) {
		if (result->borrowed_tx) {
			result->borrowed_tx->InvalidateConnection();
			result->borrowed_tx = nullptr;
			result->done = true;
		} else {
			result->connection.Invalidate();
		}
		ClickHouseConnection::ThrowError("starting scan", sql, e);
	}
	result->remote_sql = std::move(sql);
	return std::move(result);
}

static std::unique_ptr<GlobalTableFunctionState> ClickHouseInitGlobalState(ClientContext &context,
                                                                      TableFunctionInitInput &input) {
	return ClickHouseInitGlobalStateInternal(context, input, false);
}

static std::unique_ptr<GlobalTableFunctionState> ClickHouseInitGlobalStateFilterPushdown(ClientContext &context,
                                                                                    TableFunctionInitInput &input) {
	return ClickHouseInitGlobalStateInternal(context, input, true);
}

//! Value-addressed materialization (the parquet-lookup analogue for a remote
//! ClickHouse). The request's key columns ship as the native external-data
//! table `lookup` (columns k0..kN); result column 0 is the 1-based ordinal of
//! the requested key -- consumed into pk_survivors, never emitted -- and the
//! survivors of columns [1, N] materialize into output columns [0, N-1] as
//! maximal runs, so the bulk column copies stay intact.
OperatorResultType ClickHouseLookupScan(ExecutionContext &context, TableFunctionInput &data, DataChunk &keys,
                                        DataChunk &output) {
	auto &gstate = data.global_state->Cast<ClickHouseGlobalState>();
	try {
		// `done` means no request is streaming, so these keys start a new one;
		// otherwise this call continues draining the request the previous call
		// began (duckdb re-invokes with the same input chunk after
		// HAVE_MORE_OUTPUT).
		if (gstate.done) {
			clickhouse::Block block;
			for (idx_t c = 0; c < keys.ColumnCount(); c++) {
				block.AppendColumn(absl::StrCat("k", c), BuildLookupColumn(keys.data[c], keys.size()));
			}
			clickhouse::ExternalTables external_tables;
			external_tables.push_back({"lookup", block});
			gstate.Conn().BeginSelectWithExternalData(
			    context.client, ClickHouseConnection::MakeQuery(context.client, gstate.remote_sql), external_tables);
			gstate.done = false;
			gstate.current_block.reset();
			gstate.block_offset = 0;
			gstate.lookup_key_count = keys.size();
			gstate.lookup_seen.assign(keys.size(), false);
		}
		while (true) {
			if (gstate.done) {
				if (output.size() == 0) {
					output.SetChildCardinality(0);
				}
				return OperatorResultType::NEED_MORE_INPUT;
			}
			if (!gstate.current_block || gstate.block_offset >= gstate.current_block->GetRowCount()) {
				auto block = gstate.Conn().NextBlock();
				if (!block) {
					gstate.done = true;
					if (output.size() == 0) {
						output.SetChildCardinality(0);
					}
					return OperatorResultType::NEED_MORE_INPUT;
				}
				gstate.rows_seen.fetch_add(block->GetRowCount(), std::memory_order_relaxed);
				gstate.current_block = std::move(block);
				gstate.block_offset = 0;
				continue;
			}
			auto &block = *gstate.current_block;
			auto ord_col = block[0]->As<clickhouse::ColumnInt64>();
			if (!ord_col) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
				                ERR_MSG("clickhouse_lookup expects an Int64 first result column"));
			}
			idx_t dst = output.size();
			idx_t run_start = gstate.block_offset;
			idx_t run_len = 0;
			const idx_t block_rows = block.GetRowCount();
			auto flush = [&]() {
				if (run_len == 0) {
					return;
				}
				for (idx_t c = 0; c < output.ColumnCount() && c + 1 < block.GetColumnCount(); c++) {
					ClickHouseColumnToVector(*block[c + 1], output.data[c], run_start, run_len, dst);
				}
				dst += run_len;
				run_len = 0;
			};
			while (gstate.block_offset < block_rows && dst + run_len < STANDARD_VECTOR_SIZE) {
				const auto row = gstate.block_offset;
				const auto ord = ord_col->At(row);
				if (ord >= 1 && static_cast<idx_t>(ord) <= gstate.lookup_key_count && !gstate.lookup_seen[ord - 1]) {
					gstate.lookup_seen[ord - 1] = true;
					data.pk_survivors[dst + run_len] = static_cast<idx_t>(ord) - 1;
					if (run_len == 0) {
						run_start = row;
					}
					run_len++;
				} else {
					flush();
				}
				gstate.block_offset++;
			}
			flush();
			output.SetChildCardinality(dst);
			if (output.size() == STANDARD_VECTOR_SIZE || gstate.block_offset < block_rows) {
				return OperatorResultType::HAVE_MORE_OUTPUT;
			}
		}
	} catch (const clickhouse::Error &e) {
		ClickHouseConnection::ThrowError("during lookup", gstate.remote_sql, e);
	}
}

static void ClickHouseScan(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &gstate = data.global_state->Cast<ClickHouseGlobalState>();
	try {
		while (true) {
			if (gstate.done) {
				if (output.size() == 0) {
					output.SetChildCardinality(0);
				}
				return;
			}
			if (!gstate.current_block || gstate.block_offset >= gstate.current_block->GetRowCount()) {
				auto block = gstate.Conn().NextBlock();
				if (!block) {
					gstate.done = true;
					if (output.size() == 0) {
						output.SetChildCardinality(0);
					}
					return;
				}
				gstate.rows_seen.fetch_add(block->GetRowCount(), std::memory_order_relaxed);
				gstate.current_block = std::move(block);
				gstate.block_offset = 0;
				continue;
			}
			auto &block = *gstate.current_block;
			const idx_t base = output.size();
			idx_t remaining = block.GetRowCount() - gstate.block_offset;
			idx_t count = MinValue<idx_t>(remaining, STANDARD_VECTOR_SIZE - base);
			if (count == 0) {
				return;
			}
			for (idx_t c = 0; c < output.ColumnCount() && c < block.GetColumnCount(); c++) {
				ClickHouseColumnToVector(*block[c], output.data[c], gstate.block_offset, count, base);
			}
			output.SetChildCardinality(base + count);
			gstate.block_offset += count;
			if (gstate.local_filter_executor && count > 0) {
				SelectionVector sel(count);
				idx_t approved = gstate.local_filter_executor->SelectExpression(output, sel);
				if (approved == 0) {
					// Every row of this slice was filtered out; an empty chunk would end
					// the scan prematurely, so pull the next slice instead.
					output.SetChildCardinality(0);
					continue;
				}
				if (approved < count) {
					output.Slice(sel, approved);
					output.Flatten();
					output.SetChildCardinality(approved);
				}
			}
			return;
		}
	} catch (const clickhouse::Error &e) {
		ClickHouseConnection::ThrowError("during scan", gstate.remote_sql, e);
	}
}

static BindInfo ClickHouseGetBindInfo(const optional_ptr<FunctionData> bind_data_p) {
	auto &bind_data = bind_data_p->Cast<ClickHouseBindData>();
	BindInfo info(ScanType::EXTERNAL);
	info.table = bind_data.table_entry;
	return info;
}

static void ClickHouseScanSerialize(Serializer &serializer, const optional_ptr<FunctionData> bind_data_p,
                                    const BoundTableFunction &function) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("ClickHouseScanSerialize"));
}

static std::unique_ptr<FunctionData> ClickHouseScanDeserialize(Deserializer &deserializer, BoundTableFunction &function) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("ClickHouseScanDeserialize"));
}

// Report the remote table's approximate row count (captured at bind from
// system.tables.total_rows) so the optimizer can order joins sensibly instead of
// assuming ~1 row. Unknown counts yield no estimate. The postgres analog is
// PostgresScanCardinality.
static std::unique_ptr<NodeStatistics> ClickHouseScanCardinality(ClientContext &context, const FunctionData *bind_data_p) {
	auto &bind_data = bind_data_p->Cast<ClickHouseBindData>();
	if (!bind_data.has_cardinality) {
		return nullptr;
	}
	return std::make_unique<NodeStatistics>(bind_data.approx_row_count);
}

// Scan progress = rows decoded / approx_row_count (the postgres analog is
// PostgresScanProgress over page indices). Returns -1 when the row count is
// unknown, which DuckDB treats as "indeterminate". A pushed LIMIT/filter makes
// the denominator an over-estimate, so progress can finish below 100 -- capped.
static double ClickHouseScanProgress(ClientContext &context, const FunctionData *bind_data_p,
                                     const GlobalTableFunctionState *gstate_p) {
	auto &bind_data = bind_data_p->Cast<ClickHouseBindData>();
	auto &gstate = gstate_p->Cast<ClickHouseGlobalState>();
	if (!bind_data.has_cardinality || bind_data.approx_row_count == 0) {
		return -1;
	}
	double progress = 100.0 * static_cast<double>(gstate.rows_seen.load(std::memory_order_relaxed)) /
	                  static_cast<double>(bind_data.approx_row_count);
	return MinValue<double>(100.0, progress);
}

// EXPLAIN rendering: name the remote table and surface the pushed-down ORDER BY /
// LIMIT clauses. "Projections" is deliberately NOT emitted so the framework keeps
// appending its own Projections/Filters sections after these keys.
static InsertionOrderPreservingMap<std::string> ClickHouseScanToString(TableFunctionToStringInput &input) {
	InsertionOrderPreservingMap<std::string> result;
	result["Function"] = absl::AsciiStrToUpper(input.table_function.GetName().GetIdentifierName());
	if (!input.bind_data) {
		return result;
	}
	auto &bind_data = input.bind_data->Cast<ClickHouseBindData>();
	if (!bind_data.from_query) {
		result["Table"] = absl::StrCat(bind_data.database, ".", bind_data.table);
	}
	auto trim_leading = [](std::string_view s) {
		auto pos = s.find_first_not_of(' ');
		return pos == std::string_view::npos ? s : s.substr(pos);
	};
	if (!bind_data.order_by_and_limit.order_by_clause.empty()) {
		result["Pushed Order"] = trim_leading(bind_data.order_by_and_limit.order_by_clause);
	}
	if (!bind_data.order_by_and_limit.limit_clause.empty()) {
		result["Pushed Limit"] = trim_leading(bind_data.order_by_and_limit.limit_clause);
	}
	return result;
}

ClickHouseScanFunction::ClickHouseScanFunction()
    : TableFunction("clickhouse_scan", {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR},
                    ClickHouseScan, ClickHouseBind, ClickHouseInitGlobalState) {
	required_capability = RoleCapability::Superuser;
	serialize = ClickHouseScanSerialize;
	deserialize = ClickHouseScanDeserialize;
	get_bind_info = ClickHouseGetBindInfo;
	cardinality = ClickHouseScanCardinality;
	table_scan_progress = ClickHouseScanProgress;
	to_string = ClickHouseScanToString;
	projection_pushdown = true;
}

ClickHouseScanFunctionFilterPushdown::ClickHouseScanFunctionFilterPushdown()
    : TableFunction("clickhouse_scan_pushdown", {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR},
                    ClickHouseScan, ClickHouseBind, ClickHouseInitGlobalStateFilterPushdown) {
	required_capability = RoleCapability::Superuser;
	serialize = ClickHouseScanSerialize;
	deserialize = ClickHouseScanDeserialize;
	get_bind_info = ClickHouseGetBindInfo;
	cardinality = ClickHouseScanCardinality;
	table_scan_progress = ClickHouseScanProgress;
	to_string = ClickHouseScanToString;
	projection_pushdown = true;
	filter_pushdown = true;
}

} // namespace duckdb
