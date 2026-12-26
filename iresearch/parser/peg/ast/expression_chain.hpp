////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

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

struct ParsedOperator {
  std::string name;
  bool is_any_all = false;
  bool is_any = true;
};

struct BinaryExpressionTail {
  std::string op;
  std::unique_ptr<ParsedExpression> expression;
  optional_idx query_location;
};

struct CollateExpressionTail {
  std::string collation;
  std::optional<std::vector<std::unique_ptr<ParsedExpression>>> cast;
};

struct OperandTails {
  std::optional<std::vector<std::unique_ptr<ParsedExpression>>> cast;
  std::optional<std::vector<CollateExpressionTail>> collate;
  std::optional<std::vector<std::unique_ptr<ParsedExpression>>> at_time_zone;
  std::optional<std::vector<BinaryExpressionTail>> exponentiation;
  std::optional<std::vector<BinaryExpressionTail>> multiplicative;
  std::optional<std::vector<BinaryExpressionTail>> additive;
  std::optional<std::vector<BinaryExpressionTail>> bitwise;
};

struct OtherOperatorTail {
  ParsedOperator op;
  std::unique_ptr<ParsedExpression> expression;
  bool is_subquery = false;
  std::unique_ptr<OperandTails> tails;
};

struct PredicateTails {
  OperandTails operand;
  std::optional<std::vector<OtherOperatorTail>> other_operator;
};

struct BetweenInLikeOperator {
  bool has_not = false;
  std::unique_ptr<ParsedExpression> expression;
};

struct InPredicate : BetweenInLikeOperator {
  PredicateTails tails;
};

struct IsExpressionContinuation {
  std::unique_ptr<ParsedExpression> is_test;
  PredicateTails tails;
  std::optional<std::vector<InPredicate>> in_predicate;
  std::optional<BetweenInLikeOperator> between_like_op;
  std::optional<std::vector<ComparisonExpressionTail>> comparison;
  std::optional<std::vector<IsDistinctFromTail>> is_distinct_from;
};

}  // namespace duckdb
