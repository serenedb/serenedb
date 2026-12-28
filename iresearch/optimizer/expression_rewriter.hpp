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

#include "iresearch/common/identifier.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/optimizer/rule.hpp"
#include "iresearch/planner/logical_operator_visitor.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"

namespace duckdb {

class ClientContext;

//! The ExpressionRewriter performs a set of fixed rewrite rules on the
//! expressions that occur in a SQL statement
class ExpressionRewriter : public LogicalOperatorVisitor {
 public:
  explicit ExpressionRewriter(ClientContext& context) : context(context) {}

 public:
  //! The set of rules as known by the Expression Rewriter
  std::vector<std::unique_ptr<Rule>> rules;

  ClientContext& context;

 public:
  void VisitOperator(LogicalOperator& op) override;
  void VisitExpression(std::unique_ptr<Expression>* expression) override;
  void VisitOperatorWithoutDerivation(LogicalOperator& op);
  bool DerivesFilters() const { return derives_filters; }

  // Generates either a constant_or_null(child) expression
  static std::unique_ptr<Expression> ConstantOrNull(
    ClientContext& context, std::unique_ptr<Expression> child, Value value);
  static std::unique_ptr<Expression> ConstantOrNull(
    ClientContext& context, std::vector<std::unique_ptr<Expression>> children,
    Value value);

  optional_ptr<Expression> CurrentParent() const { return current_parent; }
  bool InRootConjunction() const { return in_root_conjunction; }
  bool ChildThrows() const { return child_throws; }
  void MarkThrows() { throws = true; }
  bool ChildNotFoldable() const { return child_not_foldable; }
  void MarkNotFoldable() { not_foldable = true; }

 private:
  struct RuleSet {
    std::vector<std::reference_wrapper<Rule>> rules;
    identifier_map_t<std::vector<std::reference_wrapper<Rule>>> function_rules;
  };

  //! Apply a set of rules to a specific expression
  std::unique_ptr<Expression> ApplyRules(LogicalOperator& op,
                                         std::unique_ptr<Expression> expr,
                                         bool& changes_made,
                                         bool is_root = false);
  bool RewriteLambdaBody(LogicalOperator& op, Expression& expr);
  const std::vector<std::reference_wrapper<Rule>>& RulesFor(
    const Expression& expr);
  std::vector<std::reference_wrapper<Rule>> SelectRules(
    ExpressionClass expression_class, ExpressionType expression_type,
    optional_ptr<const Identifier> function_name) const;

  optional_ptr<LogicalOperator> op;
  optional_ptr<Expression> current_parent;
  bool in_root_conjunction = false;
  bool child_throws = false;
  bool throws = false;
  bool child_not_foldable = false;
  bool not_foldable = false;
  bool derives_filters = true;
  irs::containers::NodeHashMap<uint16_t, RuleSet> rule_sets;
  idx_t rule_sets_rule_count = 0;
};

}  // namespace duckdb
