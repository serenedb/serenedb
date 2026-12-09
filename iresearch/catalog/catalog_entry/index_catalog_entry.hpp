//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/catalog_entry/index_catalog_entry.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/standard_entry.hpp"
#include "iresearch/common/query_context.hpp"
#include "iresearch/parser/parsed_data/create_index_info.hpp"
#include "iresearch/storage/table/row_group_collection.hpp"
#include "iresearch/storage/table_storage_info.hpp"

namespace duckdb {

struct DataTableInfo;

//! An index catalog entry
class IndexCatalogEntry : public StandardEntry {
public:
	static constexpr const CatalogType Type = CatalogType::INDEX_ENTRY;
	static constexpr const char *Name = "index";

public:
	//! Create an IndexCatalogEntry
	IndexCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateIndexInfo &info);

	//! The SQL of the CREATE INDEX statement
	string sql;
	//! Additional index options
	case_insensitive_map_t<Value> options;

	//! The index type (ART, B+-tree, Skip-List, ...)
	string index_type;
	//! The index constraint type
	IndexConstraintType index_constraint_type;
	//! The column ids of the indexed table
	vector<column_t> column_ids;
	//! The set of expressions to index by
	vector<unique_ptr<ParsedExpression>> expressions;
	vector<unique_ptr<ParsedExpression>> parsed_expressions;
	//! The partial-index predicate (CREATE INDEX ... WHERE <predicate>)
	unique_ptr<ParsedExpression> where_clause;
	//! The opclass per indexed column; empty string means none was specified
	vector<string> column_opclasses;
	//! Per-column opclass options, parallel to column_opclasses
	vector<std::optional<case_insensitive_map_t<Value>>> column_opclass_options;
	idx_t table_oid;

public:
	//! Returns the CreateIndexInfo
	unique_ptr<CreateInfo> GetInfo() const override;
	//! Returns the original CREATE INDEX SQL
	string ToSQL() const override;

	virtual Identifier GetSchemaName() const = 0;
	virtual Identifier GetTableName() const = 0;
	virtual optional_ptr<CatalogEntry> GetRelation(CatalogTransaction transaction) const;
	virtual void InitializeColumnSegmentInfoScan(ColumnSegmentInfoScanState &state) const {
	}
	virtual bool ScanColumnSegmentInfo(const QueryContext &context, ColumnSegmentInfoScanState &state,
	                                   vector<ColumnSegmentInfo> &result) const {
		return false;
	}

	//! Returns true, if this index is UNIQUE
	bool IsUnique() const;
	//! Returns true, if this index is a PRIMARY KEY
	bool IsPrimary() const;
};

} // namespace duckdb
