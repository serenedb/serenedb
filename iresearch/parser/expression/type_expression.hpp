//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/expression/type_expression.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/identifier.hpp"
#include <vector>
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/parser/reference.hpp"

namespace duckdb {

class TypeExpression : public ParsedExpression {
public:
	static constexpr const ExpressionClass TYPE = ExpressionClass::TYPE;

	TypeExpression(QualifiedName qualified_name, std::vector<std::unique_ptr<ParsedExpression>> children);

public:
	//! The type expression that binds back to `type`. The inverse of binding a TypeExpression: every
	//! parameterised built-in is written out with its parameters, and a type that carries an alias (a
	//! user-defined type) is named by that alias. Throws for types that have no SQL spelling.
	DUCKDB_API static std::unique_ptr<TypeExpression> FromLogicalType(const LogicalType &type);
	DUCKDB_API static std::unique_ptr<TypeExpression> Bound(const LogicalType &type);
	//! Whether the type ID has a SQL spelling
	DUCKDB_API static bool IsSQLType(LogicalTypeId id);
	//! Whether the complete type can be written as a SQL type expression
	DUCKDB_API static bool CanRepresent(const LogicalType &type);

	Reference reference;

	const QualifiedName &GetQualifiedName() const {
		return qualified_name;
	}
	QualifiedName &GetQualifiedNameMutable() {
		return qualified_name;
	}
	void SetQualifiedName(QualifiedName name) {
		qualified_name = std::move(name);
	}
	const Identifier &GetTypeName() const {
		return qualified_name.name;
	}
	const std::vector<std::unique_ptr<ParsedExpression>> &GetChildren() const {
		return children;
	}
	std::vector<std::unique_ptr<ParsedExpression>> &GetChildren() {
		return children;
	}
	const LogicalType &GetBoundType() const {
		return bound_type;
	}
	auto &BoundType(this auto &self) {
		return self.bound_type;
	}

public:
	std::string ToString() const override;

	std::unique_ptr<ParsedExpression> Copy() const override;

	bool Equals(const ParsedExpression &other) const override;
	hash_t NodeHash() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<ParsedExpression> Deserialize(Deserializer &deserializer);

private:
	TypeExpression();

	QualifiedName qualified_name;

	//! Children of the type expression (e.g. type parameters)
	std::vector<std::unique_ptr<ParsedExpression>> children;

	//! The type this expression was made from, which binding returns as is
	LogicalType bound_type = LogicalType::INVALID;
};

} // namespace duckdb
