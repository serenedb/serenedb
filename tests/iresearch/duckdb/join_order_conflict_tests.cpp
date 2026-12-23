////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <absl/strings/str_cat.h>

#include <cstdint>
#include <iresearch/common/enums/expression_type.hpp>
#include <iresearch/common/projection_index.hpp>
#include <iresearch/common/table_index.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/optimizer/join_order/join_order_operator.hpp>
#include <iresearch/optimizer/join_order/join_relation_set.hpp>
#include <iresearch/optimizer/join_order/query_graph.hpp>
#include <iresearch/optimizer/join_order/relation_index.hpp>
#include <iresearch/planner/column_binding.hpp>
#include <iresearch/planner/expression.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/expression/bound_comparison_expression.hpp>
#include <iresearch/planner/expression/bound_conjunction_expression.hpp>
#include <iresearch/planner/expression/bound_operator_expression.hpp>
#include <iresearch/planner/joinside.hpp>
#include <iresearch/utils/containers/node_hash_map.hpp>
#include <iresearch/utils/containers/node_hash_set.hpp>
#include <memory>
#include <utility>
#include <vector>

#include "tests_shared.hpp"

namespace {

using duckdb::BoundColumnRefExpression;
using duckdb::BoundComparisonExpression;
using duckdb::BoundConjunctionExpression;
using duckdb::BoundOperatorExpression;
using duckdb::ColumnBinding;
using duckdb::Expression;
using duckdb::ExpressionType;
using duckdb::JoinCondition;
using duckdb::JoinOrderConflictDetector;
using duckdb::JoinOrderOperator;
using duckdb::JoinOrderOperatorType;
using duckdb::JoinRelationSet;
using duckdb::JoinRelationSetManager;
using duckdb::LogicalType;
using duckdb::ProjectionIndex;
using duckdb::QueryGraphEdges;
using duckdb::RelationIndex;
using duckdb::TableIndex;
using enum duckdb::JoinOrderOperatorType;

constexpr JoinOrderOperatorType kJoinTypes[] = {INNER, LEFT, SEMI, ANTI};

std::unique_ptr<Expression> Column(TableIndex table) {
  return std::make_unique<BoundColumnRefExpression>(
    LogicalType::INTEGER, ColumnBinding{table, ProjectionIndex{0}});
}

std::vector<JoinCondition> Comparison(TableIndex left, TableIndex right,
                                      ExpressionType type) {
  std::vector<JoinCondition> result;
  result.emplace_back(Column(left), Column(right), type);
  return result;
}

std::vector<JoinCondition> NonRejectingDisjunction(TableIndex shared,
                                                   TableIndex other) {
  auto equality = BoundComparisonExpression::Create(
    ExpressionType::COMPARE_EQUAL, Column(shared), Column(other));
  auto is_not_null = std::make_unique<BoundOperatorExpression>(
    ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN);
  is_not_null->GetChildrenMutable().push_back(Column(other));
  std::vector<JoinCondition> result;
  result.emplace_back(std::make_unique<BoundConjunctionExpression>(
    ExpressionType::CONJUNCTION_OR, std::move(equality),
    std::move(is_not_null)));
  return result;
}

irs::containers::NodeHashMap<TableIndex, RelationIndex> IdentityMapping() {
  irs::containers::NodeHashMap<TableIndex, RelationIndex> mapping;
  for (uint32_t i = 0; i < 3; ++i) {
    mapping.emplace(TableIndex{i}, RelationIndex{i});
  }
  return mapping;
}

struct JoinTree {
  JoinRelationSetManager sets;
  JoinRelationSet& r0 = sets.GetJoinRelation(RelationIndex{0});
  JoinRelationSet& r1 = sets.GetJoinRelation(RelationIndex{1});
  JoinRelationSet& r2 = sets.GetJoinRelation(RelationIndex{2});
  JoinRelationSet& r01 = sets.Union(r0, r1);
  JoinRelationSet& r12 = sets.Union(r1, r2);
  std::vector<std::unique_ptr<JoinOrderOperator>> operators;

  const JoinOrderOperator& Build(
    JoinOrderOperatorType child, JoinOrderOperatorType parent,
    bool child_on_right, JoinRelationSet& syntactic_set,
    std::vector<JoinCondition> child_conditions,
    std::vector<JoinCondition> parent_conditions,
    const irs::containers::NodeHashMap<TableIndex, RelationIndex>& mapping) {
    operators.reserve(2);
    operators.push_back(std::make_unique<JoinOrderOperator>(
      0, child, child_on_right ? r1 : r0, child_on_right ? r2 : r1,
      child_on_right ? r12 : r01, std::move(child_conditions)));
    operators.push_back(std::make_unique<JoinOrderOperator>(
      1, parent, child_on_right ? r0 : r01, child_on_right ? r12 : r2,
      syntactic_set, std::move(parent_conditions)));
    auto& op = *operators.back();
    auto& children = child_on_right ? op.right_operators : op.left_operators;
    children.push_back(*operators.front());
    JoinOrderConflictDetector::Build(operators, sets, mapping);
    return op;
  }
};

TEST(JoinOrderConflictTest, ConditionalSemiJoinAssociativity) {
  for (auto comparison : {ExpressionType::COMPARE_EQUAL,
                          ExpressionType::COMPARE_NOT_DISTINCT_FROM}) {
    JoinTree tree;
    const auto& parent = tree.Build(
      SEMI, SEMI, false, tree.r12,
      Comparison(TableIndex{0}, TableIndex{1}, ExpressionType::COMPARE_EQUAL),
      Comparison(TableIndex{1}, TableIndex{2}, comparison), IdentityMapping());
    const bool associative = comparison == ExpressionType::COMPARE_EQUAL;
    EXPECT_EQ(parent.total_set.get().count, associative ? 2 : 3);
    EXPECT_EQ(JoinOrderConflictDetector::IsApplicable(parent, tree.r1, tree.r2),
              associative);
  }
}

TEST(JoinOrderConflictTest, NonInnerDescendantExpandsTotalEligibility) {
  JoinTree tree;
  const auto& parent = tree.Build(LEFT, ANTI, false, tree.r12, {}, {}, {});
  EXPECT_EQ(parent.total_set.get().count, 3);
  EXPECT_TRUE(parent.conflict_rules.empty());
  EXPECT_FALSE(
    JoinOrderConflictDetector::IsApplicable(parent, tree.r1, tree.r2));
}

TEST(JoinOrderConflictTest, AbsorbedConflictsPreserveOperatorOwnership) {
  struct Case {
    JoinOrderOperatorType child;
    bool child_on_right;
    bool must_apply;
  };
  constexpr Case cases[] = {
    {LEFT, false, true}, {LEFT, true, true}, {INNER, false, false}};
  for (const auto& test : cases) {
    JoinTree tree;
    auto& all = tree.sets.Union(tree.r01, tree.r2);
    const auto& parent =
      tree.Build(test.child, INNER, test.child_on_right, all, {}, {}, {});
    EXPECT_EQ(parent.total_set.get().count, parent.syntactic_set.get().count);
    EXPECT_TRUE(parent.conflict_rules.empty());
    EXPECT_EQ(JoinOrderConflictDetector::MustApplyAsOperator(parent),
              test.must_apply);
  }
}

TEST(JoinOrderConflictTest, ConditionalAssociativityUsesOnlySharedInput) {
  JoinTree tree;
  const auto& parent = tree.Build(
    SEMI, SEMI, true, tree.r01,
    NonRejectingDisjunction(TableIndex{1}, TableIndex{2}),
    Comparison(TableIndex{0}, TableIndex{1}, ExpressionType::COMPARE_EQUAL),
    IdentityMapping());
  EXPECT_EQ(parent.total_set.get().count, 3);
  EXPECT_TRUE(parent.conflict_rules.empty());
  EXPECT_FALSE(
    JoinOrderConflictDetector::IsApplicable(parent, tree.r0, tree.r1));
}

std::vector<JoinCondition> SemiConditions(JoinOrderOperatorType type) {
  if (type == SEMI) {
    return Comparison(TableIndex{1}, TableIndex{2},
                      ExpressionType::COMPARE_EQUAL);
  }
  return {};
}

TEST(JoinOrderConflictTest, AssociativityMatrix) {
  for (auto child : kJoinTypes) {
    for (auto parent : kJoinTypes) {
      SCOPED_TRACE(absl::StrCat("child ", static_cast<uint32_t>(child),
                                ", parent ", static_cast<uint32_t>(parent)));
      JoinTree tree;
      const auto& op = tree.Build(child, parent, false, tree.r12, {},
                                  SemiConditions(parent), IdentityMapping());
      const bool associative =
        child == INNER || (child == SEMI && parent == SEMI);
      EXPECT_EQ(op.total_set.get().count, associative ? 2 : 3);
    }
  }
}

TEST(JoinOrderConflictTest, RightAssociativeCommutativeMatrix) {
  for (auto parent : kJoinTypes) {
    for (auto child : kJoinTypes) {
      SCOPED_TRACE(absl::StrCat("parent ", static_cast<uint32_t>(parent),
                                ", child ", static_cast<uint32_t>(child)));
      JoinTree tree;
      auto& r02 = tree.sets.Union(tree.r0, tree.r2);
      const auto& op = tree.Build(child, parent, true, r02,
                                  SemiConditions(child), {}, IdentityMapping());
      EXPECT_EQ(op.total_set.get().count,
                parent == INNER && child == INNER ? 2 : 3);
    }
  }
}

TEST(JoinOrderConflictTest, ExplicitCrossProductPreservesSides) {
  JoinTree tree;
  auto& empty =
    tree.sets.GetJoinRelation(irs::containers::NodeHashSet<RelationIndex>{});
  tree.operators.push_back(std::make_unique<JoinOrderOperator>(
    0, CROSS_PRODUCT, tree.r01, tree.r2, empty, std::vector<JoinCondition>{}));
  JoinOrderConflictDetector::Build(tree.operators, tree.sets, {});
  const auto& op = *tree.operators.front();
  EXPECT_FALSE(JoinOrderConflictDetector::MustApplyAsOperator(op));
  EXPECT_TRUE(JoinOrderConflictDetector::IsApplicable(op, tree.r0, tree.r2));
  EXPECT_TRUE(JoinOrderConflictDetector::IsApplicable(op, tree.r2, tree.r1));
  EXPECT_FALSE(JoinOrderConflictDetector::IsApplicable(op, tree.r0, tree.r1));
}

TEST(JoinOrderConflictTest, QueryGraphDistinguishesGeneratedCrossProducts) {
  JoinRelationSetManager sets;
  auto& left = sets.GetJoinRelation(RelationIndex{0});
  auto& right = sets.GetJoinRelation(RelationIndex{1});
  QueryGraphEdges graph;
  graph.CreateEdge(left, right, nullptr);
  graph.CreateEdge(left, right, nullptr, nullptr, true);
  const auto connections = graph.GetConnections(left, right);
  ASSERT_EQ(connections.size(), 2);
  EXPECT_NE(connections[0].get().generated_cross_product,
            connections[1].get().generated_cross_product);
}

}  // namespace
