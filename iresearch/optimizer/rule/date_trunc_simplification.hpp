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

#include "iresearch/common/enums/date_part_specifier.hpp"
#include "iresearch/optimizer/rule.hpp"

namespace duckdb {

// DateTruncSimplificationRule rewrites an expression of the form
//
//    date_trunc(part, column) <op> const_rhs
//
// such that the date_trunc is instead applied to the constant RHS and then
// simplified further. The rules applied are as follows:
//
//   date_trunc(part, column) >= const_rhs   -->   column >= date_trunc(part,
//   date_add(const_rhs, INTERVAL 1 part))
//    - but if date_trunc(const_rhs) = const_rhs, then we can do column >=
//    const_rhs
//
//   date_trunc(part, column) <= const_rhs   -->   column <= date_trunc(part,
//   date_add(const_rhs, INTERVAL 1 part))
//
//   date_trunc(part, column) >  const_rhs   -->   column >= date_trunc(part,
//   date_add(const_rhs, INTERVAL 1 part))
//    - note the change from > to >=!
//
//   date_trunc(part, column) <  const_rhs   -->   column <  date_trunc(part,
//   date_add(const_rhs, INTERVAL 1 part))
//    - but if date_trunc(const_rhs) = const_rhs, then we can do column <
//    const_rhs
//
//   date_trunc(part, column) == const_rhs   -->   column >= date_trunc(part,
//   const_rhs) AND
//                                                    column <  date_trunc(part,
//                                                    date_add(const_rhs,
//                                                    INTERVAL 1 part))
//    - but if date_trunc(const_rhs) != const_rhs, then this one is
//    unsatisfiable
//
//   date_trunc(part, column) <> const_rhs   -->   column <  date_trunc(part,
//   const_rhs) OR
//                                                    column >= date_trunc(part,
//                                                    date_add(const_rhs,
//                                                    INTERVAL 1 part))
//    - but if date_trunc(const_rhs) != const_rhs, then this is always satisfied
//
//   date_trunc(part, column) IS NOT DISTINCT FROM const_rhs  --> (column >=
//   date_trunc(part, const_rhs) AND
//                                                                 column <
//                                                                 date_trunc(part,
//                                                                     date_add(const_rhs,
//                                                                     INTERVAL
//                                                                     1 part))
//                                                                     AND
//                                                                 column IS NOT
//                                                                 NULL)
//    - but if const_rhs is NULL, then this is just 'column IS NULL'
//
//   date_trunc(part, column) IS DISTINCT FROM const_rhs  -->  (column <
//   date_trunc(part, const_rhs) OR
//                                                              column >=
//                                                              date_trunc(part,
//                                                                  date_add(const_rhs,
//                                                                  INTERVAL 1
//                                                                  part)) OR
//                                                              column IS NULL)
//    - but if const_rhs is NULL, then this is just 'column IS NOT NULL'
//
class DateTruncSimplificationRule final : public Rule {
 public:
  constexpr DateTruncSimplificationRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

  static std::string DatePartToFunc(const DatePartSpecifier& date_part);

  static std::unique_ptr<Expression> CreateTrunc(
    ClientContext& context, const BoundConstantExpression& date_part,
    const BoundConstantExpression& rhs, const LogicalType& return_type);
  static std::unique_ptr<Expression> CreateTruncAdd(
    ClientContext& context, const BoundConstantExpression& date_part,
    const BoundConstantExpression& rhs, const LogicalType& return_type);

  static bool DateIsTruncated(ClientContext& context,
                              const BoundConstantExpression& date_part,
                              const BoundConstantExpression& rhs);
  static bool IsInfinity(const Value& value);
  static std::unique_ptr<Expression> CopyColumn(
    ClientContext& context, const BoundColumnRefExpression& column_part,
    const LogicalType& return_type);
  static void ReplaceDateTruncWithColumn(
    ClientContext& context, std::unique_ptr<Expression>& column_side,
    std::unique_ptr<Expression>& constant_side,
    const BoundColumnRefExpression& column_part,
    const LogicalType& return_type);

  static std::unique_ptr<Expression> CastAndEvaluate(
    ClientContext& context, std::unique_ptr<Expression> rhs,
    const LogicalType& return_type);

 private:
  static constexpr std::string_view kFunctions[] = {"date_trunc", "datetrunc"};
  static constexpr ExpressionPattern kArguments[] = {
    {.classes = Classes(ExpressionClass::BOUND_CONSTANT)},
    {},
  };
  static constexpr ExpressionPattern kSides[] = {
    {.classes = Classes(ExpressionClass::BOUND_FUNCTION),
     .functions = kFunctions,
     .children = kArguments,
     .match = ExpressionPattern::Children::All},
    {.classes = Classes(ExpressionClass::BOUND_CONSTANT)},
  };
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_FUNCTION),
    .types = kComparisons,
    .children = kSides,
    .match = ExpressionPattern::Children::AllInAnyOrder,
  };
};

}  // namespace duckdb
