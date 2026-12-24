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
#include "iresearch/storage/table_storage_info.hpp"

namespace duckdb {

//! An index catalog entry
class IndexCatalogEntry : public StandardEntry {
public:
	static constexpr const CatalogType Type = CatalogType::INDEX_ENTRY;
	static constexpr const char *Name = "index";

public:
	//! Create an IndexCatalogEntry
	IndexCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateIndexInfo &info);

	//! The SQL of the CREATE INDEX statement
	std::string sql;
	//! Additional index options
	case_insensitive_map_t<Value> options;

	//! The index type (ART, B+-tree, Skip-List, ...)
	std::string index_type;
	//! The index constraint type
	IndexConstraintType index_constraint_type;
	//! The column ids of the indexed table
	std::vector<column_t> column_ids;
	//! The set of expressions to index by
	std::vector<std::unique_ptr<ParsedExpression>> expressions;
	std::vector<std::unique_ptr<ParsedExpression>> parsed_expressions;
	//! The partial-index predicate (CREATE INDEX ... WHERE <predicate>)
	std::unique_ptr<ParsedExpression> where_clause;
	//! The opclass per indexed column; empty string means none was specified
	std::vector<std::string> column_opclasses;
	//! Per-column opclass options, parallel to column_opclasses
	std::vector<std::optional<case_insensitive_map_t<Value>>> column_opclass_options;
	idx_t table_oid;
	bool backs_constraint = false;

public:
	using CatalogEntry::GetInfo;
	//! Returns the CreateIndexInfo
	std::unique_ptr<CreateInfo> GetInfo() const override;
	//! Returns the original CREATE INDEX SQL
	std::string ToSQL() const override;
	virtual std::unique_ptr<CreateInfo> GetCopyInfo(CatalogTransaction transaction) const;

	virtual Identifier GetSchemaName() const = 0;
	virtual Identifier GetTableName() const = 0;
	virtual optional_ptr<CatalogEntry> GetRelation(CatalogTransaction transaction) const;
	void InitializeColumnSegmentInfoScan(ColumnSegmentInfoScanState &state) const {
	}
	virtual bool ScanColumnSegmentInfo(const QueryContext &context, ColumnSegmentInfoScanState &state,
	                                   std::vector<ColumnSegmentInfo> &result) const {
		return false;
	}

	//! Returns true, if this index is UNIQUE
	bool IsUnique() const;
	//! Returns true, if this index is a PRIMARY KEY
	bool IsPrimary() const;
};

} // namespace duckdb
