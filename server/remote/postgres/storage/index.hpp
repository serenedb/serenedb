//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/postgres_index.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/parser/parsed_data/create_index_info.hpp"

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
