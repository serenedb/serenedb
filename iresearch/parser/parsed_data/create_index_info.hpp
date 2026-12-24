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
#include "iresearch/common/enums/order_type.hpp"
#include "iresearch/common/types/value.hpp"
#include <vector>
#include "iresearch/parser/parsed_data/create_info.hpp"
#include "iresearch/parser/parsed_expression.hpp"

#include "iresearch/common/identifier.hpp"

#include <optional>

namespace duckdb {

struct IndexKeyOrder {
	OrderType type = OrderType::ORDER_DEFAULT;
	OrderByNullType null_order = OrderByNullType::ORDER_DEFAULT;
};

struct CreateIndexInfo : public CreateInfo {
	static constexpr std::string_view kIncludedOpclass = "included";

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
	std::string index_type;
	//! The index constraint type
	IndexConstraintType constraint_type = IndexConstraintType::NONE;
	//! The column ids of the indexed table
	std::vector<column_t> column_ids;
	//! The set of expressions to index by
	std::vector<std::unique_ptr<ParsedExpression>> expressions;
	std::vector<std::unique_ptr<ParsedExpression>> parsed_expressions;
	//! The partial-index predicate (CREATE INDEX ... WHERE <predicate>)
	std::unique_ptr<ParsedExpression> where_clause;

	//! The opclass (parameter name) per indexed column; empty string means no opclass was specified
	std::vector<std::string> column_opclasses;
	//! Optional per-column opclass options, parsed from `col opclass (k = v, ...)`.
	//! Parallel to column_opclasses; entry is nullopt when no parens were given,
	//! and an (empty or non-empty) map when parens were present in the source SQL.
	std::vector<std::optional<case_insensitive_map_t<Value>>> column_opclass_options;
	std::vector<IndexKeyOrder> key_orders;
	idx_t table_oid = 0;

	//! The types of the logical columns (necessary for scanning the table during CREATE INDEX)
	std::vector<LogicalType> scan_types;
	//! The names of the logical columns (necessary for scanning the table during CREATE INDEX)
	std::vector<Identifier> names;

public:
	DUCKDB_API std::unique_ptr<CreateInfo> Copy() const override;
	std::string ToString() const override;
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<CreateInfo> Deserialize(Deserializer &deserializer);

	std::vector<std::string> ExpressionsToList() const;
	std::string ExpressionsToString() const;
	std::string OptionsToString() const;
	bool IsIncludedColumn(idx_t i) const;

	std::vector<std::string> GetOpclassesForSerialization() const;
	std::vector<std::optional<case_insensitive_map_t<Value>>> GetOpclassOptionsForSerialization() const;
	void FinalizeDeserialization();
};

} // namespace duckdb
