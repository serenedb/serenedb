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

#include <absl/algorithm/container.h>
#include <absl/hash/hash.h>

#include <algorithm>
#include <array>
#include <memory>
#include <string_view>
#include <utility>
#include <vector>

#include "server/parser/expression_map.hpp"
#include "server/parser/parser.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/reference.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

constexpr auto kAnd = duckdb::ExpressionType::CONJUNCTION_AND;
constexpr auto kOr = duckdb::ExpressionType::CONJUNCTION_OR;
constexpr duckdb::idx_t kLevels = 200;

using ExpressionPtr = std::unique_ptr<duckdb::Expression>;

std::unique_ptr<duckdb::ParsedExpression> Parse(std::string_view text) {
  auto list = duckdb::Parser::GetBuiltinParser().ParseExpressionList(text);
  EXPECT_EQ(list.size(), 1) << text;
  return std::move(list[0]);
}

struct Counts {
  size_t hashed = 0;
  size_t compared = 0;
};

class CountedReference final : public duckdb::BoundReferenceExpression {
 public:
  CountedReference(duckdb::idx_t index, Counts& counts)
    : BoundReferenceExpression{duckdb::LogicalType::BOOLEAN, index},
      _counts{counts} {}

  bool Equals(const duckdb::BaseExpression& other) const final {
    ++_counts.compared;
    return BoundReferenceExpression::Equals(other);
  }

  void HashNode(absl::Hasher& hasher) const final {
    ++_counts.hashed;
    BoundReferenceExpression::HashNode(hasher);
  }

 private:
  Counts& _counts;
};

class ExpressionMap : public ::testing::Test {
 protected:
  ExpressionPtr Reference(duckdb::idx_t index) {
    return std::make_unique<CountedReference>(index, counts);
  }

  static ExpressionPtr Conjunction(duckdb::ExpressionType type, auto... terms) {
    std::vector<ExpressionPtr> children;
    (children.push_back(std::move(terms)), ...);
    return duckdb::BoundConjunctionExpression::Create(type,
                                                      std::move(children));
  }

  ExpressionPtr Alternating(duckdb::idx_t innermost, bool flipped) {
    auto expr = Reference(innermost);
    for (duckdb::idx_t level = 1; level <= kLevels; ++level) {
      const auto type = level % 2 == 0 ? kAnd : kOr;
      expr = flipped ? Conjunction(type, std::move(expr), Reference(level))
                     : Conjunction(type, Reference(level), std::move(expr));
    }
    return expr;
  }

  Counts counts;
};

void ForEachNode(const duckdb::ParsedExpression& expr, auto&& visit) {
  visit(expr);
  for (const auto& child : expr.Children()) {
    ForEachNode(child, visit);
  }
}

void ForEachNode(const duckdb::Expression& expr, auto&& visit) {
  visit(expr);
  duckdb::ExpressionIterator::EnumerateChildren(
    expr, [&](const duckdb::Expression& child) { ForEachNode(child, visit); });
}

}  // namespace

TEST(ParsedExpressionMap, EqualExpressionsHaveOneHashAndOneNodeCount) {
  const std::vector<std::vector<std::string_view>> texts = {
    {"a", "A", "a AS b"},
    {"b"},
    {"a + b", "A + B", "(a) + (b)", "a + b AS total"},
    {"b + a"},
    {"a = 1 AND b = 2", "A = 1 AND B = 2"},
    {"b = 2 AND a = 1"},
    {"a = 1 OR b = 2"},
    {"a BETWEEN 1 AND 2", "A BETWEEN 1 AND 2"},
    {"CAST(a AS INTEGER)", "a::INTEGER", "A::INTEGER"},
    {"CAST(a AS DECIMAL(10, 2))", "a::DECIMAL(10, 2)"},
    {"CAST(a AS DECIMAL(10, 3))"},
    {"TRY_CAST(a AS INTEGER)"},
    {"CASE WHEN a THEN b ELSE c END", "CASE WHEN A THEN B ELSE C END"},
    {"CASE a WHEN 1 THEN b ELSE c END", "CASE A WHEN 1 THEN B ELSE C END"},
    {"sum(a)", "SUM(A)"},
    {"sum(DISTINCT a)", "SUM(DISTINCT A)"},
    {"sum(a) FILTER (WHERE b > 1)", "SUM(A) FILTER (WHERE B > 1)"},
    {"string_agg(a, ',' ORDER BY b, c DESC)",
     "STRING_AGG(A, ',' ORDER BY B, C DESC)"},
    {"string_agg(a, ',' ORDER BY b, c)"},
    {"string_agg(a, ',' ORDER BY b, c NULLS FIRST)"},
    {"string_agg(a, ',' ORDER BY b, c NULLS LAST)"},
    {"sum(a) OVER (PARTITION BY b, c ORDER BY d)",
     "SUM(A) OVER (PARTITION BY B, C ORDER BY D)"},
    {"sum(a) OVER (PARTITION BY b, c ORDER BY d "
     "ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING)",
     "SUM(A) OVER (PARTITION BY B, C ORDER BY D "
     "ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING)"},
    {"list_transform(l, lambda x: x + 1)",
     "list_transform(L, lambda X: X + 1)"},
    {"(SELECT max(a) FROM t WHERE b = 1)",
     "(SELECT MAX(A) FROM T WHERE B = 1)"},
    {"a IN (SELECT b FROM t)", "A IN (SELECT B FROM T)"},
    {"* REPLACE (1 AS x, 2 AS y, 3 AS z)",
     "* REPLACE (3 AS z, 1 AS x, 2 AS y)"},
    {"* REPLACE (2 AS x, 1 AS y, 3 AS z)"},
    {"* EXCLUDE (a, b)", "* EXCLUDE (B, A)"},
    {"* EXCLUDE (a, c)"},
    {"* RENAME (a AS x, b AS y)", "* RENAME (B AS Y, A AS X)"},
    {"* RENAME (a AS y, b AS x)"},
  };
  std::vector<std::unique_ptr<duckdb::ParsedExpression>> firsts;
  for (const auto& same : texts) {
    auto first = Parse(same[0]);
    for (const auto text : same) {
      const auto other = Parse(text);
      ASSERT_TRUE(first->Equals(*other)) << text;
      EXPECT_EQ(first->Hash(), other->Hash()) << text;
      EXPECT_EQ(first->CountNodes(), other->CountNodes()) << text;
    }
    for (size_t i = 0; i < firsts.size(); ++i) {
      EXPECT_FALSE(first->Equals(*firsts[i])) << same[0] << ' ' << texts[i][0];
      EXPECT_NE(first->Hash(), firsts[i]->Hash())
        << same[0] << ' ' << texts[i][0];
    }
    firsts.push_back(std::move(first));
  }
}

TEST(ParsedExpressionMap, FindsEveryNodeThatEqualsAKey) {
  std::vector<std::unique_ptr<duckdb::ParsedExpression>> keys;
  duckdb::SubexpressionMap<duckdb::ParsedExpression, size_t> map;
  const auto expr = Parse(
    "CASE WHEN lower(C) = 'x' THEN ((A + 1) * b) + ((a + 1) * c) "
    "ELSE (a + 2) * B - sum(a) FILTER (WHERE a + 1 > (A + 1) * B) END");
  EXPECT_FALSE(map.Find(*expr));
  EXPECT_TRUE(map.IsLargerThanKeys(*expr));
  for (const auto text : {"a", "a + 1", "(a + 1) * b", "lower(c)"}) {
    const auto& key = keys.emplace_back(Parse(text));
    map[*key] = keys.size() - 1;
  }
  size_t found = 0;
  ForEachNode(*expr, [&](const duckdb::ParsedExpression& node) {
    const auto expected =
      absl::c_find_if(keys, [&](const auto& key) { return key->Equals(node); });
    const auto entry = map.Find(node);
    ASSERT_EQ(static_cast<bool>(entry), expected != keys.end())
      << node.ToString();
    if (entry) {
      EXPECT_EQ(&entry->first.Get(), expected->get()) << node.ToString();
      EXPECT_EQ(keys[entry->second].get(), expected->get()) << node.ToString();
      ++found;
    }
  });
  EXPECT_EQ(found, 13);
  EXPECT_TRUE(map.IsLargerThanKeys(*expr));
  for (const auto& key : keys) {
    EXPECT_FALSE(map.IsLargerThanKeys(*key)) << key->ToString();
  }
  const auto again = Parse("A + 1");
  map[*again] = 7;
  EXPECT_EQ(map.size(), keys.size());
  EXPECT_EQ(map.Find(*keys[1])->second, 7);
}

TEST(ParsedExpressionMap, KeysCompareTheirHashFirst) {
  const auto plus = Parse("a + b");
  const auto same = Parse("A + B");
  const auto swapped = Parse("b + a");
  const duckdb::ExpressionKey key{*plus};
  EXPECT_TRUE(key == duckdb::ExpressionKey{*plus});
  EXPECT_TRUE(key == duckdb::ExpressionKey{*same});
  EXPECT_FALSE(key == duckdb::ExpressionKey(*same, key.Hash() + 1));
  EXPECT_FALSE(key == duckdb::ExpressionKey{*swapped});
  EXPECT_FALSE(key == duckdb::ExpressionKey(*swapped, key.Hash()));
}

TEST_F(ExpressionMap, KeysHashOnceAndOnlyWhenNeeded) {
  const auto expr = Reference(1);
  const auto copy = Reference(1);
  const auto other = Reference(2);
  const duckdb::ExpressionKey key{*expr};
  EXPECT_TRUE(key == duckdb::ExpressionKey{*copy});
  EXPECT_FALSE(key == duckdb::ExpressionKey{*other});
  EXPECT_EQ(counts.hashed, 0);
  const auto hash = key.Hash();
  key.PointTo(*copy);
  EXPECT_EQ(&key.Get(), copy.get());
  EXPECT_EQ(key.Hash(), hash);
  EXPECT_EQ(counts.hashed, 1);
}

TEST_F(ExpressionMap, AKeyMovesOnToItsCopy) {
  duckdb::expression_map_t<int> map;
  auto expr = Conjunction(kAnd, Reference(1), Reference(2));
  const auto copy = Conjunction(kAnd, Reference(1), Reference(2));
  map.try_emplace(duckdb::ExpressionKey{*expr}, 7)
    .first->first.PointTo(*copy);
  expr.reset();
  EXPECT_EQ(map.find(duckdb::ExpressionKey{*copy})->second, 7);
  EXPECT_FALSE(map.try_emplace(duckdb::ExpressionKey{*copy}, 8).second);
}

TEST_F(ExpressionMap, ConjunctionsAreMultisetsOfTheirTerms) {
  constexpr size_t kTerms = 4;
  constexpr size_t kValues = 3;
  using Terms = std::array<duckdb::idx_t, kTerms>;
  std::vector<std::pair<Terms, ExpressionPtr>> conjunctions;
  for (size_t number = 0; number < 81; ++number) {
    Terms terms;
    std::vector<ExpressionPtr> children;
    for (size_t i = 0, digits = number; i < kTerms; ++i, digits /= kValues) {
      terms[i] = digits % kValues;
      children.push_back(Reference(terms[i]));
    }
    absl::c_sort(terms);
    conjunctions.emplace_back(terms, duckdb::BoundConjunctionExpression::Create(
                                       kAnd, std::move(children)));
  }
  for (const auto& [terms, expr] : conjunctions) {
    for (const auto& [other_terms, other] : conjunctions) {
      const bool same = terms == other_terms;
      EXPECT_EQ(expr->Equals(*other), same)
        << expr->ToString() << ' ' << other->ToString();
      EXPECT_EQ(expr->Hash() == other->Hash(), same)
        << expr->ToString() << ' ' << other->ToString();
      EXPECT_EQ(expr->CountNodes(), other->CountNodes());
    }
  }
}

TEST_F(ExpressionMap, HashIsTheSameFromHashedChildren) {
  const auto expr = Alternating(0, false);
  const auto hash = [](this const auto& self,
                       const duckdb::Expression& node) -> duckdb::hash_t {
    return node.Hash(self);
  };
  EXPECT_EQ(hash(*expr), expr->Hash());
}

TEST_F(ExpressionMap, NestedConjunctionsCompareInLinearTimeWithoutHashing) {
  const auto expr = Alternating(0, false);
  const auto same = Alternating(0, false);
  const auto flipped = Alternating(0, true);
  const auto other = Alternating(kLevels + 1, false);
  const auto other_flipped = Alternating(kLevels + 1, true);
  EXPECT_EQ(expr->Hash(), flipped->Hash());
  EXPECT_EQ(expr->CountNodes(), flipped->CountNodes());
  EXPECT_NE(expr->Hash(), other->Hash());
  EXPECT_EQ(other->Hash(), other_flipped->Hash());
  counts = {};
  EXPECT_TRUE(expr->Equals(*same));
  EXPECT_EQ(counts.compared, kLevels + 1);
  EXPECT_TRUE(expr->Equals(*flipped));
  EXPECT_FALSE(expr->Equals(*other));
  EXPECT_FALSE(expr->Equals(*other_flipped));
  EXPECT_LE(counts.compared, 8 * kLevels);
  EXPECT_EQ(counts.hashed, 0);
}

TEST_F(ExpressionMap, NodesAreCountedUpToTheLimit) {
  const auto expr = Alternating(0, false);
  const auto nodes = expr->CountNodes();
  EXPECT_EQ(nodes, 2 * kLevels + 1);
  for (duckdb::idx_t limit = 0; limit <= nodes + 1; ++limit) {
    EXPECT_EQ(expr->CountNodes(limit), std::min(nodes, limit + 1));
  }
}

TEST_F(ExpressionMap, LookingUpEveryNodeHashesOnlyThoseAsLargeAsAKey) {
  const auto expr = Alternating(0, false);
  const auto one = Reference(7);
  const auto three = Conjunction(kOr, Reference(1), Reference(0));
  duckdb::SubexpressionMap<duckdb::Expression, bool> map;
  map[*one] = true;
  map[*three] = true;
  counts = {};
  size_t found = 0;
  ForEachNode(*expr, [&](const duckdb::Expression& node) {
    found += static_cast<bool>(map.Find(node));
  });
  EXPECT_EQ(found, 2);
  EXPECT_EQ(counts.hashed, kLevels + 1 + 2);
}
