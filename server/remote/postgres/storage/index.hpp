//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/postgres_index.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/execution/operator.hpp"
#include "server/catalog/entry/table.hpp"
#include "server/parser/parsed_data/create_index_info.hpp"

namespace duckdb {

//! PhysicalCreateSequence represents a CREATE SEQUENCE command
class PostgresCreateIndex : public PhysicalOperator {
public:
	explicit PostgresCreateIndex(PhysicalPlan &physical_plan, std::unique_ptr<CreateIndexInfo> info,
	                             TableCatalogEntry &table);

	std::unique_ptr<CreateIndexInfo> info;
	TableCatalogEntry &table;

public:
	// Source interface
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

	bool IsSource() const override {
		return true;
	}
};

} // namespace duckdb
