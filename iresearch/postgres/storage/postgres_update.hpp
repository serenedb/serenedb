//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/postgres_update.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/common/index_vector.hpp"

namespace duckdb {

class PostgresUpdate : public PhysicalOperator {
public:
	PostgresUpdate(PhysicalPlan &physical_plan, LogicalOperator &op, TableCatalogEntry &table,
	               std::vector<PhysicalIndex> columns, std::vector<std::unique_ptr<Expression>> expressions);

	//! The table to delete from
	TableCatalogEntry &table;
	//! The set of columns to update
	std::vector<PhysicalIndex> columns;
	std::vector<PhysicalIndex> default_columns;
	//! Expressions to execute
	std::vector<std::unique_ptr<Expression>> expressions;
	//! Whether or not we can keep the copy alive during Sink calls
	bool keep_copy_alive = true;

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
