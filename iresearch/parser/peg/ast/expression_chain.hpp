#pragma once

#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {

struct IsDistinctFromTail {
	ExpressionType comparison_type;
	std::unique_ptr<ParsedExpression> expression;
};

struct ComparisonExpressionTail {
	ExpressionType comparison_type;
	std::unique_ptr<ParsedExpression> expression;
};

struct BetweenInLikeOperator {
	bool has_not = false;
	std::unique_ptr<ParsedExpression> expression;
	std::vector<std::unique_ptr<ParsedExpression>> casts;
};

struct ParsedOperator {
	std::string name;
	bool is_any_all = false;
	bool is_any = true;
};

//! A '->' or '->>' operator that directly follows the operand of a '->'
struct ArrowChainLink {
	bool is_double_arrow = false;
	std::unique_ptr<ParsedExpression> expression;
};

struct OtherOperatorTail {
	ParsedOperator op;
	std::unique_ptr<ParsedExpression> expression;
	//! Whether the right-hand side is a subquery, as in ANY(SELECT ...)
	bool is_subquery = false;
	//! Set for the '->' operator, whose operand may be followed by a chain of arrows
	bool is_arrow = false;
	std::vector<ArrowChainLink> arrow_chain;
};

//! The operand of a '->' and the arrows chained behind it
struct ArrowBody {
	std::unique_ptr<ParsedExpression> expression;
	std::vector<ArrowChainLink> arrow_chain;
};

enum class ExpressionTailType : uint8_t { IS_TEST, DISTINCT, COMPARISON, OTHER_OPERATOR, CAST };

struct IsExpressionTail {
	ExpressionTailType type = ExpressionTailType::IS_TEST;
	std::unique_ptr<ParsedExpression> test;
	IsDistinctFromTail distinct;
	ComparisonExpressionTail comparison;
	OtherOperatorTail other;
	std::unique_ptr<ParsedExpression> cast;
};

struct BinaryExpressionTail {
	std::string op;
	std::unique_ptr<ParsedExpression> expression;
	optional_idx query_location;
};

} // namespace duckdb
