//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/parsed_data/bound_create_table_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/acl.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/planner/bound_constraint.hpp"
#include "iresearch/planner/expression.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/storage/table/persistent_table_data.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/catalog/catalog_entry/table_column_type.hpp"
#include "iresearch/catalog/catalog_entry/column_dependency_manager.hpp"
#include "iresearch/catalog/dependency_list.hpp"
#include "iresearch/storage/table_storage_info.hpp"

namespace duckdb {
class CatalogEntry;

struct BoundSerialSequence {
	Identifier column;
	Identifier name;
	vector<Identifier> dependents;
	Permissions permissions;
};

struct BoundCreateTableInfo {
	explicit BoundCreateTableInfo(SchemaCatalogEntry &schema, unique_ptr<CreateInfo> base_p)
	    : schema(schema), base(std::move(base_p)) {
		D_ASSERT(base);
	}

	//! The schema to create the table in
	SchemaCatalogEntry &schema;
	//! The base CreateInfo object
	unique_ptr<CreateInfo> base;
	//! Column dependency manager of the table
	ColumnDependencyManager column_dependency_manager;
	//! List of constraints on the table
	vector<unique_ptr<Constraint>> constraints;
	SubDependency subdependency;
	vector<BoundSerialSequence> serial_sequences;
	//! The existing table data on disk (if any)
	unique_ptr<PersistentTableData> data;
	//! CREATE TABLE from QUERY
	unique_ptr<LogicalOperator> query;
	//! Indexes created by this table
	vector<IndexStorageInfo> indexes;

	CreateTableInfo &Base() {
		D_ASSERT(base);
		return base->Cast<CreateTableInfo>();
	}
	void AddSubDependency(AlterTableType alter, const Identifier &name);
};

} // namespace duckdb
