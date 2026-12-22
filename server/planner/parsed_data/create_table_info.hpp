//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/parsed_data/bound_create_table_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/catalog/acl.hpp"
#include "server/parser/parsed_data/create_table_info.hpp"
#include "server/planner/bound_constraint.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/operator/operator.hpp"
#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "server/catalog/entry/table_column_type.hpp"
#include "server/catalog/entry/column_dependency_manager.hpp"
#include "server/catalog/dependency_list.hpp"

namespace duckdb {
class CatalogEntry;

struct BoundSerialSequence {
	Identifier column;
	Identifier name;
	std::vector<Identifier> dependents;
	Permissions permissions;
};

struct BoundCreateTableInfo {
	explicit BoundCreateTableInfo(SchemaCatalogEntry &schema, std::unique_ptr<CreateInfo> base_p)
	    : schema(schema), base(std::move(base_p)) {
		D_ASSERT(base);
	}

	//! The schema to create the table in
	SchemaCatalogEntry &schema;
	//! The base CreateInfo object
	std::unique_ptr<CreateInfo> base;
	//! Column dependency manager of the table
	ColumnDependencyManager column_dependency_manager;
	//! List of constraints on the table
	std::vector<std::unique_ptr<Constraint>> constraints;
	SubDependency subdependency;
	std::vector<BoundSerialSequence> serial_sequences;
	//! CREATE TABLE from QUERY
	std::unique_ptr<LogicalOperator> query;

	CreateTableInfo &Base() {
		D_ASSERT(base);
		return base->Cast<CreateTableInfo>();
	}
	void AddSubDependency(AlterTableType alter, const Identifier &name);
};

} // namespace duckdb
