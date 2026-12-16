#include "iresearch/clickhouse/storage/clickhouse_update.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <ranges>

#include "iresearch/clickhouse/storage/clickhouse_catalog.hpp"
#include "iresearch/clickhouse/storage/clickhouse_transaction.hpp"
#include "iresearch/clickhouse/storage/clickhouse_table_entry.hpp"
#include "iresearch/clickhouse/clickhouse_connection.hpp"
#include "iresearch/clickhouse/clickhouse_types.hpp"

#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/operator/logical_update.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"

#include <clickhouse/client.h>
#include <clickhouse/exceptions.h>

#include "iresearch/utils/containers/node_hash_map.hpp"

namespace duckdb {

ClickHouseUpdate::ClickHouseUpdate(PhysicalPlan &physical_plan, LogicalOperator &op, TableCatalogEntry &table,
                                   std::vector<PhysicalIndex> columns_p, std::vector<std::unique_ptr<Expression>> expressions_p,
                                   std::string pk_column_p)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, op.types, 1), table(table),
      columns(std::move(columns_p)), expressions(std::move(expressions_p)), pk_column(std::move(pk_column_p)) {
}

//===--------------------------------------------------------------------===//
// States
//===--------------------------------------------------------------------===//
class ClickHouseUpdateGlobalState : public GlobalSinkState {
public:
	explicit ClickHouseUpdateGlobalState(ClickHouseTableEntry &table) : table(table), update_count(0) {
	}

	ClickHouseTableEntry &table;
	idx_t update_count;
	std::vector<std::string> column_names;
	std::vector<int64_t> ids;
	//! Per update column, the rendered new-value literal for each captured row (parallel to `ids`).
	std::vector<std::vector<std::string>> values;
};

std::unique_ptr<GlobalSinkState> ClickHouseUpdate::GetGlobalSinkState(ClientContext &context) const {
	auto &ch_table = table.Cast<ClickHouseTableEntry>();
	auto result = std::make_unique<ClickHouseUpdateGlobalState>(ch_table);
	for (auto &column : columns) {
		result->column_names.push_back(
		    ch_table.GetColumns().GetColumn(LogicalIndex(column.index)).GetName().GetIdentifierName());
	}
	result->values.resize(columns.size());
	return std::move(result);
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
SinkResultType ClickHouseUpdate::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &gstate = input.global_state.Cast<ClickHouseUpdateGlobalState>();
	chunk.Flatten();

	auto &row_identifiers = chunk.data[chunk.ColumnCount() - 1];
	auto row_data = FlatVector::GetData<int64_t>(row_identifiers);

	for (idx_t i = 0; i < expressions.size(); i++) {
		if (expressions[i]->GetExpressionType() == ExpressionType::VALUE_DEFAULT) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("SET DEFAULT is not supported for updates of a ClickHouse table"));
		}
		D_ASSERT(expressions[i]->GetExpressionType() == ExpressionType::BOUND_REF);
		auto &binding = expressions[i]->Cast<BoundReferenceExpression>();
		auto &value_vector = chunk.data[binding.Index()];
		for (idx_t r = 0; r < chunk.size(); r++) {
			gstate.values[i].push_back(ClickHouseValueLiteral(value_vector.GetValue(r)));
		}
	}
	for (idx_t r = 0; r < chunk.size(); r++) {
		gstate.ids.push_back(row_data[r]);
	}
	gstate.update_count += chunk.size();
	return SinkResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
SinkFinalizeType ClickHouseUpdate::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                            OperatorSinkFinalizeInput &input) const {
	auto &gstate = input.global_state.Cast<ClickHouseUpdateGlobalState>();
	if (gstate.ids.empty()) {
		return SinkFinalizeType::READY;
	}

	// The same id can reach the sink several times -- rows sharing a non-unique key, or
	// one row matched repeatedly through a join (UPDATE .. FROM). The keyed multiIf can
	// only express ONE value per id: dedup occurrences whose rendered values agree,
	// refuse when they differ -- per-row identities are inexpressible via the key.
	irs::containers::NodeHashMap<int64_t, idx_t> first_occurrence;
	std::vector<idx_t> rows;
	for (idx_t r = 0; r < gstate.ids.size(); r++) {
		const auto [it, inserted] = first_occurrence.try_emplace(gstate.ids[r], r);
		if (inserted) {
			rows.push_back(r);
			continue;
		}
		for (idx_t c = 0; c < gstate.column_names.size(); c++) {
			if (gstate.values[c][r] != gstate.values[c][it->second]) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_CARDINALITY_VIOLATION),
				                ERR_MSG("Cannot UPDATE ClickHouse table \"", gstate.table.table, "\": the key \"",
				                        pk_column,
				                        "\" used as the row identifier is not unique, and rows sharing key value ",
				                        static_cast<long long>(gstate.ids[r]), " would receive different new values"));
			}
		}
	}

	const std::string pk = ClickHouseQuoteIdentifier(pk_column);
	const std::string id_list =
	    absl::StrJoin(rows, ",", [&](std::string *out, idx_t row) { absl::StrAppend(out, gstate.ids[row]); });

	// multiIf rather than CASE: ClickHouse lowers a `CASE pk WHEN ...` chain to
	// transform(), which rejects wide types (e.g. Int128); multiIf takes any type.
	const std::string assignments = absl::StrJoin(
	    std::views::iota(size_t {0}, gstate.column_names.size()), ", ", [&](std::string *out, size_t c) {
		    const std::string col = ClickHouseQuoteIdentifier(gstate.column_names[c]);
		    absl::StrAppend(out, col, " = multiIf(", absl::StrJoin(rows, "", [&](std::string *cases, auto r) {
			                    absl::StrAppend(cases, pk, " = ", gstate.ids[r], ", ", gstate.values[c][r], ", ");
		                    }),
		                    col, ")");
	    });

	std::string sql = absl::StrCat("ALTER TABLE ", ClickHouseQuoteIdentifier(gstate.table.database), ".",
	                          ClickHouseQuoteIdentifier(gstate.table.table), " UPDATE ", assignments, " WHERE ", pk,
	                          " IN (", id_list, ") SETTINGS mutations_sync = 1");

	auto &transaction = ClickHouseTransaction::Get(context, gstate.table.catalog);
	auto &connection = transaction.GetConnection();
	// Guard against mutating rows that merely share a (non-unique) key value. `rows`
	// holds one entry per distinct key. Very large id lists can exceed the server's
	// max_query_size -- a loud error (per-statement settings would lift it).
	VerifyRowIdCoverage(context, connection, gstate.table.database, gstate.table.table, pk_column, id_list, rows.size(),
	                    "UPDATE");
	try {
		connection.Execute(context, sql);
	} catch (const clickhouse::Error &e) {
		throw IOException("ClickHouse error during UPDATE: %s", e.what());
	}
	return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// GetData
//===--------------------------------------------------------------------===//
SourceResultType ClickHouseUpdate::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                   OperatorSourceInput &input) const {
	auto &gstate = sink_state->Cast<ClickHouseUpdateGlobalState>();
	chunk.SetChildCardinality(1);
	chunk.data[0].SetValue(0, Value::BIGINT(gstate.update_count));
	return SourceResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Helpers
//===--------------------------------------------------------------------===//
std::string ClickHouseUpdate::GetName() const {
	return "CLICKHOUSE_UPDATE";
}

InsertionOrderPreservingMap<std::string> ClickHouseUpdate::ParamsToString() const {
	InsertionOrderPreservingMap<std::string> result;
	result["Table Name"] = table.name.GetIdentifierName();
	return result;
}

//===--------------------------------------------------------------------===//
// Plan
//===--------------------------------------------------------------------===//
PhysicalOperator &ClickHouseCatalog::PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner,
                                                LogicalUpdate &op, PhysicalOperator &plan) {
	if (op.return_chunk) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("RETURNING clause not supported for updates of a ClickHouse table"));
	}
	auto &ch_table = op.table.Cast<ClickHouseTableEntry>();
	std::string pk_column;
	if (!ch_table.TryGetRowIdColumn(pk_column)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Cannot UPDATE ClickHouse table ", SQLQuotedIdentifier::ToString(ch_table.name),
		                        ": it has no single integer PRIMARY KEY to use as a row identifier"));
	}
	auto &update = planner.Make<ClickHouseUpdate>(op, op.table, std::move(op.columns), std::move(op.expressions),
	                                              std::move(pk_column));
	update.children.push_back(plan);
	return update;
}

} // namespace duckdb
