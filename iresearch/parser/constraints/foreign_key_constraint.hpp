//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/constraints/foreign_key_constraint.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/constraint.hpp"
#include <vector>

namespace duckdb {

class ForeignKeyConstraint : public Constraint {
public:
	static constexpr const ConstraintType TYPE = ConstraintType::FOREIGN_KEY;

public:
	DUCKDB_API ForeignKeyConstraint(std::vector<Identifier> pk_columns, std::vector<Identifier> fk_columns, ForeignKeyInfo info);

	//! The set of main key table's columns
	std::vector<Identifier> pk_columns;
	//! The set of foreign key table's columns
	std::vector<Identifier> fk_columns;
	ForeignKeyInfo info;

public:
	DUCKDB_API std::string ToString() const override;

	DUCKDB_API std::unique_ptr<Constraint> Copy() const override;
	DUCKDB_API bool Equals(const Constraint &other) const override;

	DUCKDB_API void Serialize(Serializer &serializer) const override;
	DUCKDB_API static std::unique_ptr<Constraint> Deserialize(Deserializer &deserializer);

private:
	ForeignKeyConstraint();
};

} // namespace duckdb
