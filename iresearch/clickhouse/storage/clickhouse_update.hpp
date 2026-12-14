//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/clickhouse_update.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/common/index_vector.hpp"
#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

class ClickHouseUpdate : public PhysicalOperator {
public:
	ClickHouseUpdate(PhysicalPlan &physical_plan, LogicalOperator &op, TableCatalogEntry &table,
	                 std::vector<PhysicalIndex> columns, std::vector<std::unique_ptr<Expression>> expressions, std::string pk_column);

	//! The table to update
	TableCatalogEntry &table;
	//! The set of columns to update
	std::vector<PhysicalIndex> columns;
	//! Expressions to execute (bound references into the input chunk)
	std::vector<std::unique_ptr<Expression>> expressions;
	//! Primary-key column used as the row identifier in the remote UPDATE
	std::string pk_column;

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
