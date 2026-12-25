//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/catalog_entry/struct_field_remap.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/error_data.hpp"
#include "iresearch/parser/column_definition.hpp"
#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {

// Result of computing a nested-STRUCT field DDL (ADD/DROP/RENAME FIELD): the
// column's new full type and the remap_struct USING expression that rewrites
// existing data, so a catalog can produce the ALTER COLUMN TYPE USING form
// instead of reimplementing the (subtle, by-name) struct remap.
struct StructFieldRemap {
	LogicalType new_type;
	std::unique_ptr<ParsedExpression> remap_expression;
	ErrorData error;
};

//! Build the (new_type, remap_struct(...)) pair for ADD FIELD on column_path.
StructFieldRemap BuildAddFieldRemap(const LogicalType &column_type, const Identifier &column_name,
                                    const std::vector<Identifier> &column_path, const ColumnDefinition &new_field);
//! Build the pair for DROP FIELD on column_path.
StructFieldRemap BuildRemoveFieldRemap(const LogicalType &column_type, const std::vector<Identifier> &column_path);
//! Build the pair for RENAME FIELD on column_path -> new_name.
StructFieldRemap BuildRenameFieldRemap(const LogicalType &column_type, const std::vector<Identifier> &column_path,
                                       const std::string &new_name);

} // namespace duckdb
