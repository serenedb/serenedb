//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/expression/constant_expression.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/types.hpp"
#include "iresearch/parser/literal.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/reference.hpp"

#include <utility>

namespace duckdb {

class Value;

//! ConstantExpression represents a literal atom in the query text
class ConstantExpression : public ParsedExpression {
public:
	static constexpr const ExpressionClass TYPE = ExpressionClass::CONSTANT;

public:
	DUCKDB_API explicit ConstantExpression(Literal literal);
	template <typename Make>
	ConstantExpression(std::in_place_t, Make make)
	    : ParsedExpression(ExpressionType::VALUE_CONSTANT, ExpressionClass::CONSTANT), literal(make()) {
	}
	//! Values are not literals - use ConstantExpression::FromValue
	explicit ConstantExpression(const Value &value) = delete;

	const Literal &GetLiteral() const {
		return literal;
	}
	Literal &GetLiteralMutable() {
		return literal;
	}

public:
	DUCKDB_API static std::unique_ptr<ConstantExpression> Null();
	DUCKDB_API static std::unique_ptr<ConstantExpression> Boolean(bool value);
	DUCKDB_API static std::unique_ptr<ConstantExpression> Integer(int64_t value);
	DUCKDB_API static std::unique_ptr<ConstantExpression> Number(std::string_view text);
	DUCKDB_API static std::unique_ptr<ConstantExpression> String(std::string text);
	DUCKDB_API static std::unique_ptr<ConstantExpression> Hex(std::string text);
	DUCKDB_API static std::unique_ptr<ConstantExpression> Bit(std::string text);
	DUCKDB_API static std::unique_ptr<ConstantExpression> FromLiteral(Literal literal);

	//! Builds the parsed expression for a value: a literal when it re-binds to the same value, the constructor
	//! call the parser produces for a nested value, or a cast otherwise
	DUCKDB_API static std::unique_ptr<ParsedExpression> FromValue(const Value &value);
	//! Whether SQL needs a value constructor to preserve the type's metadata
	DUCKDB_API static bool RequiresTypeWitness(const LogicalType &type);

public:
	std::string ToString() const override;

	bool Equals(const ParsedExpression &other) const override;
	absl::HashState HashTo(absl::HashState state) const override;

	std::unique_ptr<ParsedExpression> Copy() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<ParsedExpression> Deserialize(Deserializer &deserializer);

	ObjectMark Reference() const {
		return {.oid = literal.named_oid, .builtin = literal.named_builtin};
	}

private:
	ConstantExpression();

	//! The literal as written in the query
	Literal literal;
};

} // namespace duckdb
