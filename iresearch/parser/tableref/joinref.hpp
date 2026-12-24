//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/tableref/joinref.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/identifier.hpp"
#include "iresearch/common/enums/join_type.hpp"
#include "iresearch/common/enums/joinref_type.hpp"
#include "iresearch/common/enums/order_type.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/tableref.hpp"
#include <vector>

namespace duckdb {

//! Represents a JOIN between two expressions
class JoinRef : public TableRef {
public:
	static constexpr const TableReferenceType TYPE = TableReferenceType::JOIN;

public:
	explicit JoinRef(JoinRefType ref_type = JoinRefType::REGULAR)
	    : TableRef(TableReferenceType::JOIN), type(JoinType::INNER), ref_type(ref_type) {
	}

	//! The left hand side of the join
	std::unique_ptr<TableRef> left;
	//! The right hand side of the join
	std::unique_ptr<TableRef> right;
	//! The join condition
	std::unique_ptr<ParsedExpression> condition;
	//! The join type
	JoinType type;
	//! Join condition type
	JoinRefType ref_type;
	//! If we have duplicate eliminated columns if the delim is flipped
	bool delim_flipped = false;
	//! Whether or not this is an implicit cross join
	bool is_implicit = false;
	bool left_per_outer_row = false;
	//! ASCENDING for BY DISTANCE, DESCENDING for BY SIMILARITY (NEAREST only)
	OrderType nearest_order_type = OrderType::ASCENDING;
	//! Whether APPROX was specified (NEAREST only) - defaults to EXACT, currently informational
	bool nearest_approx = false;
	//! The set of USING columns (if any)
	std::vector<Identifier> using_columns;
	//! Duplicate eliminated columns (if any)
	std::vector<std::unique_ptr<ParsedExpression>> duplicate_eliminated_columns;
	//! The ranking expression (NEAREST only)
	std::unique_ptr<ParsedExpression> ranking_expression;
	//! How many nearest rows to return per left row (NEAREST only)
	idx_t nearest_count = 1;

public:
	std::string ToString() const override;
	bool Equals(const TableRef &other_p) const override;

	std::unique_ptr<TableRef> Copy() override;

	//! Deserializes a blob back into a JoinRef
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<TableRef> Deserialize(Deserializer &source);
};
} // namespace duckdb
