//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/expression/columnref_expression.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/common/optional_idx.hpp"
#include <vector>

namespace duckdb {
struct BindingAlias;

//! Represents a reference to a column from either the FROM clause or from an
//! alias
class ColumnRefExpression : public ParsedExpression {
public:
	static constexpr const ExpressionClass TYPE = ExpressionClass::COLUMN_REF;

public:
	//! Specify both the column and table name
	ColumnRefExpression(Identifier column_name, Identifier table_name);
	//! Specify both the column and table alias
	ColumnRefExpression(Identifier column_name, const BindingAlias &alias);
	//! Only specify the column name, the table name will be derived later
	explicit ColumnRefExpression(Identifier column_name);
	//! Specify a set of names
	explicit ColumnRefExpression(std::vector<Identifier> column_names);

	static std::unique_ptr<ColumnRefExpression> MacroArgument(Identifier column_name);
	static std::unique_ptr<ColumnRefExpression> MacroArgument(Identifier column_name, Identifier table_name);
	static std::unique_ptr<ColumnRefExpression> RowMarker(std::vector<Identifier> names);

public:
	const std::vector<Identifier> &ColumnNames() const {
		return column_names;
	}
	std::vector<Identifier> &ColumnNamesMutable() {
		return column_names;
	}

	optional_idx MacroParameter() const {
		return macro_parameter;
	}
	void SetMacroParameter(optional_idx parameter) {
		macro_parameter = parameter;
	}
	bool IsMacroArgument() const {
		return macro_argument;
	}
	bool IsRowMarker() const {
		return row_marker;
	}

	bool IsQualified() const;
	const Identifier &GetColumnName() const;
	bool IsScalar() const override {
		return false;
	}

	Identifier GetName() const override;
	std::string ToString() const override;

	bool Equals(const ParsedExpression &other) const override;
	hash_t NodeHash() const override;

	std::unique_ptr<ParsedExpression> Copy() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<ParsedExpression> Deserialize(Deserializer &deserializer);

private:
	bool macro_argument = false;
	bool row_marker = false;
	//! The stack of names in order of which they appear (column_names[0].column_names[1].column_names[2]....)
	std::vector<Identifier> column_names;
	optional_idx macro_parameter;

private:
	ColumnRefExpression();
};
} // namespace duckdb
