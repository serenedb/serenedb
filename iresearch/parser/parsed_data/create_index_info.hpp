//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/create_index_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/enums/index_constraint_type.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/parser/parsed_data/create_info.hpp"
#include "iresearch/parser/parsed_expression.hpp"

#include "iresearch/common/identifier.hpp"

#include <optional>

namespace duckdb {

struct CreateIndexInfo : public CreateInfo {
	CreateIndexInfo();
	CreateIndexInfo(const CreateIndexInfo &info);

	//! The table name of the underlying table
	Identifier table;
	//! The name of the index
	const Identifier &GetIndexName() const {
		return qualified_name.Name();
	}
	void SetIndexName(Identifier name) {
		qualified_name = qualified_name.WithName(std::move(name));
	}

	//! Options values (WITH ...)
	case_insensitive_map_t<Value> options;

	//! The index type (ART, B+-tree, Skip-List, ...)
	string index_type;
	//! The index constraint type
	IndexConstraintType constraint_type = IndexConstraintType::NONE;
	//! The column ids of the indexed table
	vector<column_t> column_ids;
	//! The set of expressions to index by
	vector<unique_ptr<ParsedExpression>> expressions;
	vector<unique_ptr<ParsedExpression>> parsed_expressions;
	//! The partial-index predicate (CREATE INDEX ... WHERE <predicate>)
	unique_ptr<ParsedExpression> where_clause;

	//! The opclass (parameter name) per indexed column; empty string means no opclass was specified
	vector<string> column_opclasses;
	//! Optional per-column opclass options, parsed from `col opclass (k = v, ...)`.
	//! Parallel to column_opclasses; entry is nullopt when no parens were given,
	//! and an (empty or non-empty) map when parens were present in the source SQL.
	vector<std::optional<case_insensitive_map_t<Value>>> column_opclass_options;
	idx_t table_oid = 0;

	//! The types of the logical columns (necessary for scanning the table during CREATE INDEX)
	vector<LogicalType> scan_types;
	//! The names of the logical columns (necessary for scanning the table during CREATE INDEX)
	vector<Identifier> names;

public:
	DUCKDB_API unique_ptr<CreateInfo> Copy() const override;
	string ToString() const override;
	void Serialize(Serializer &serializer) const override;
	static unique_ptr<CreateInfo> Deserialize(Deserializer &deserializer);

	vector<string> ExpressionsToList() const;
	string ExpressionsToString() const;
	Identifier ExpressionName(idx_t index) const;

	vector<string> GetOpclassesForSerialization() const;
	vector<std::optional<case_insensitive_map_t<Value>>> GetOpclassOptionsForSerialization() const;
	void FinalizeDeserialization();
};

} // namespace duckdb
