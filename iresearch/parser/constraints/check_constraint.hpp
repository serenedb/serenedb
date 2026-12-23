//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/constraints/check_constraint.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/constraint.hpp"
#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {

//! The CheckConstraint contains an expression that must evaluate to TRUE for
//! every row in a table
class CheckConstraint : public Constraint {
public:
	static constexpr const ConstraintType TYPE = ConstraintType::CHECK;

public:
	DUCKDB_API explicit CheckConstraint(std::unique_ptr<ParsedExpression> expression);

	std::unique_ptr<ParsedExpression> expression;

public:
	DUCKDB_API std::string ToString() const override;

	DUCKDB_API std::unique_ptr<Constraint> Copy() const override;
	DUCKDB_API bool Equals(const Constraint &other) const override;
	void MarkStored() override;

	DUCKDB_API void Serialize(Serializer &serializer) const override;
	DUCKDB_API static std::unique_ptr<Constraint> Deserialize(Deserializer &deserializer);
};

} // namespace duckdb
