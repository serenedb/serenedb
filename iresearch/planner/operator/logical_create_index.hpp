//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/operator/logical_create_index.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/catalog_entry.hpp"
#include "iresearch/parser/parsed_data/create_index_info.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/function/table_function.hpp"

namespace duckdb {
class TableCatalogEntry;
struct CreateInfo;
struct AlterTableInfo;

class LogicalCreateIndex : public LogicalOperator {
public:
	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_CREATE_INDEX;

public:
	LogicalCreateIndex(std::unique_ptr<CreateIndexInfo> info_p, std::vector<std::unique_ptr<Expression>> expressions_p,
	                   CatalogEntry &target_p, std::unique_ptr<AlterTableInfo> alter_table_info = nullptr);

	//! Index creation information.
	std::unique_ptr<CreateIndexInfo> info;
	//! Either a table or a view; catalog decides how to handle each.
	CatalogEntry &table;
	// Alter table information.
	std::unique_ptr<AlterTableInfo> alter_table_info;
	//! Unbound expressions of the indexed columns.
	std::vector<std::unique_ptr<Expression>> unbound_expressions;

public:
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<LogicalOperator> Deserialize(Deserializer &deserializer);

protected:
	void ResolveTypes() override;

private:
	LogicalCreateIndex(ClientContext &context, std::unique_ptr<CreateInfo> info, std::vector<std::unique_ptr<Expression>> expressions,
	                   std::unique_ptr<ParseInfo> alter_info);
	CatalogEntry &BindTable(ClientContext &context, CreateIndexInfo &info_p);
};
} // namespace duckdb
