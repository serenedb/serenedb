//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/postgres_delete.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/execution/operator.hpp"
#include "server/session/client_context.hpp"
#include "server/catalog/entry/table.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

class PostgresDelete : public PhysicalOperator {
public:
	PostgresDelete(PhysicalPlan &physical_plan, LogicalOperator &op, TableCatalogEntry &table, idx_t row_id_index);

	//! The table to delete from
	TableCatalogEntry &table;
	idx_t row_id_index;

public:
	// Source interface
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

	bool IsSource() const override {
		return true;
	}

public:
	// Sink interface
	std::unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override;
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;
	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override;

	bool IsSink() const override {
		return true;
	}

	bool ParallelSink() const override {
		return false;
	}

	std::string GetName() const override;
	InsertionOrderPreservingMap<std::string> ParamsToString() const override;
};

} // namespace duckdb
