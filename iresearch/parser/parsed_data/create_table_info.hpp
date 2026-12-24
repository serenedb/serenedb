//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/create_table_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/parsed_data/create_info.hpp"
#include "iresearch/parser/constraint.hpp"
#include "iresearch/parser/result_modifier.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/column_list.hpp"

#include "iresearch/common/identifier.hpp"
#include "iresearch/common/optional_idx.hpp"
namespace duckdb {
class SchemaCatalogEntry;

struct CreateTableInfo : public CreateInfo {
	DUCKDB_API CreateTableInfo();
	DUCKDB_API explicit CreateTableInfo(QualifiedName qualified_name);
	DUCKDB_API CreateTableInfo(SchemaCatalogEntry &schema, const Identifier &name);

	//! Table name to insert to
	const Identifier &GetTableName() const {
		return qualified_name.Name();
	}
	void SetTableName(Identifier name) {
		qualified_name = qualified_name.WithName(std::move(name));
	}
	//! List of columns of the table
	ColumnList columns;
	//! List of constraints on the table
	std::vector<std::unique_ptr<Constraint>> constraints;
	//! CREATE TABLE as QUERY
	std::unique_ptr<SelectStatement> query;
	//! Table Partition definitions
	std::vector<std::unique_ptr<ParsedExpression>> partition_keys;
	//! Table Sort definitions
	std::vector<OrderByNode> sort_keys;
	//! Extra Table options if any
	case_insensitive_map_t<std::unique_ptr<ParsedExpression>> options;
	std::vector<Identifier> serial_columns;
	idx_t row_type_oid = 0;

public:
	DUCKDB_API std::unique_ptr<CreateInfo> Copy() const override;

	DUCKDB_API void Serialize(Serializer &serializer) const override;
	DUCKDB_API static std::unique_ptr<CreateInfo> Deserialize(Deserializer &deserializer);

	std::string DefaultConstraintName(const Constraint &constraint) const;
	std::string ExtraOptionsToString() const;
	std::string ToString() const override;
};

} // namespace duckdb
