////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <absl/strings/match.h>
#include <gtest/gtest.h>

#include <functional>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/execution/join/filter_pushdown.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/parser/parser.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/window.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/visitor.hpp"
#include "server/planner/planner.hpp"
#include "server/session/connection.hpp"
#include "tests/server/engine_context.hpp"

namespace duckdb {

using irs::utils::downCast;

namespace {
namespace {

struct BoundFunctionInfo {
  Identifier definition;
  Identifier name;
  std::vector<LogicalType> arguments;
  LogicalType return_type;
  bool is_aggregate;
};

std::unique_ptr<LogicalOperator> OptimizeIdentityQuery(
  Connection& con, const std::string& query) {
  Parser parser(*con.context);
  parser.ParseQuery(query);
  EXPECT_EQ(parser.statements.size(), 1);
  Planner planner(*con.context);
  planner.CreatePlan(std::move(parser.statements[0]));
  Optimizer optimizer(*planner.binder, *con.context);
  return optimizer.Optimize(std::move(planner.plan));
}

void CollectIdentityFunctions(const Expression& expr,
                              std::vector<BoundFunctionInfo>& result) {
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
    auto& fun = downCast<BoundFunctionExpression>(expr).Function();
    result.push_back(
      {fun.GetDefinition() ? fun.GetDefinition()->GetName() : Identifier{},
       fun.GetName(), fun.GetArguments(), fun.GetReturnType(), false});
  } else if (expr.GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE) {
    auto& fun = downCast<BoundAggregateExpression>(expr).Function();
    result.push_back(
      {fun.GetDefinition() ? fun.GetDefinition()->GetName() : Identifier{},
       fun.GetName(), fun.GetArguments(), fun.GetReturnType(), true});
  } else if (expr.GetExpressionClass() == ExpressionClass::BOUND_WINDOW) {
    auto& window = downCast<BoundWindowExpression>(expr);
    if (window.AggregateFunction()) {
      auto& fun = *window.AggregateFunction();
      result.push_back(
        {fun.GetDefinition() ? fun.GetDefinition()->GetName() : Identifier{},
         fun.GetName(), fun.GetArguments(), fun.GetReturnType(), true});
    }
    if (window.WindowFunction()) {
      auto& fun = *window.WindowFunction();
      result.push_back(
        {fun.GetDefinition() ? fun.GetDefinition()->GetName() : Identifier{},
         fun.GetName(), fun.GetArguments(), fun.GetReturnType(), false});
    }
  }
  ExpressionIterator::EnumerateChildren(expr, [&](const Expression& child) {
    CollectIdentityFunctions(child, result);
  });
}

void CollectIdentityFunctions(const LogicalOperator& op,
                              std::vector<BoundFunctionInfo>& result) {
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](const std::unique_ptr<Expression>* expr) {
      CollectIdentityFunctions(**expr, result);
    });
  for (auto& child : op.children) {
    CollectIdentityFunctions(*child, result);
  }
}
void CollectJoinFilterAggregates(const LogicalOperator& op,
                                 std::vector<BoundFunctionInfo>& result) {
  if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    auto& join = downCast<LogicalComparisonJoin>(op);
    if (join.filter_pushdown) {
      for (auto& aggregate : join.filter_pushdown->min_max_aggregates) {
        CollectIdentityFunctions(*aggregate, result);
      }
    }
  }
  for (auto& child : op.children) {
    CollectJoinFilterAggregates(*child, result);
  }
}

std::vector<BoundFunctionInfo> PlanIdentityFunctions(Connection& con,
                                                     const std::string& query) {
  std::vector<BoundFunctionInfo> result;
  auto plan = OptimizeIdentityQuery(con, query);
  CollectIdentityFunctions(*plan, result);
  return result;
}
bool IsInternalCompressionFunction(const Identifier& name) {
  return absl::StartsWith(name.GetIdentifierName(), "__internal_compress_") ||
         absl::StartsWith(name.GetIdentifierName(), "__internal_decompress_");
}

optional_idx FindIdentityFunction(
  const std::vector<BoundFunctionInfo>& functions, const Identifier& name) {
  for (idx_t i = 0; i < functions.size(); i++) {
    if (functions[i].name == name || functions[i].definition == name) {
      return i;
    }
  }
  return optional_idx();
}
const BoundFunctionInfo& RequireIdentityFunction(
  const std::vector<BoundFunctionInfo>& functions, const Identifier& name) {
  auto index = FindIdentityFunction(functions, name);
  SCOPED_TRACE(::testing::Message{} << "expected function "
                                    << name.GetIdentifierName()
                                    << " in the optimized plan");
  if (!index.IsValid()) {
    throw InternalException("Missing function %s", name.GetIdentifierName());
  }
  for (auto& fun : functions) {
    if (fun.name != name && fun.definition != name) {
      continue;
    }
    EXPECT_FALSE(fun.definition.empty()) << name.GetIdentifierName();
  }
  return functions[index.GetIndex()];
}

}  // namespace

TEST(BoundFunctionIdentityTest,
     LIKERewritesKeepTheDefinitionOfTheBuiltInTheyIntroduce) {
  Connection con;
  con.Query("CREATE TEMP TABLE strings(s VARCHAR)")->ThrowIfError();
  con.Query("INSERT INTO strings VALUES ('abc'), ('cab'), (NULL)")
    ->ThrowIfError();

  sdb::test::BeginStatement(*con.context);
  for (auto& entry : std::vector<std::pair<std::string, std::string>>{
         {"SELECT s LIKE 'abc%' FROM strings", "prefix"},
         {"SELECT s LIKE '%abc' FROM strings", "suffix"},
         {"SELECT s LIKE '%abc%' FROM strings", "contains"},
         {"SELECT s NOT LIKE 'abc%' FROM strings", "prefix"},
         {"SELECT s GLOB 'abc*' FROM strings", "prefix"}}) {
    SCOPED_TRACE(entry.first);
    auto functions = PlanIdentityFunctions(con, entry.first);
    auto& fun = RequireIdentityFunction(functions, Identifier(entry.second));
    ASSERT_TRUE(
      (fun.arguments ==
       std::vector<LogicalType>{LogicalType::VARCHAR, LogicalType::VARCHAR}));
    ASSERT_TRUE(fun.return_type == LogicalType::BOOLEAN);
    ASSERT_TRUE(!fun.is_aggregate);
  }
  con.Rollback();
}

TEST(BoundFunctionIdentityTest,
     RegexRewritesKeepTheDefinitionOfTheBuiltInTheyIntroduce) {
  Connection con;
  con.Query("CREATE TEMP TABLE strings(s VARCHAR)")->ThrowIfError();

  sdb::test::BeginStatement(*con.context);
  RequireIdentityFunction(
    PlanIdentityFunctions(con, "SELECT regexp_matches(s, 'abc') FROM strings"),
    "contains");
  RequireIdentityFunction(
    PlanIdentityFunctions(con, "SELECT regexp_matches(s, '^abc') FROM strings"),
    "prefix");
  con.Rollback();
}

TEST(BoundFunctionIdentityTest, StringPrefixRewritesKeepTheDefinitionOfPrefix) {
  Connection con;
  con.Query("CREATE TEMP TABLE strings(s VARCHAR)")->ThrowIfError();

  sdb::test::BeginStatement(*con.context);
  RequireIdentityFunction(
    PlanIdentityFunctions(con, "SELECT left(s, 3) = 'abc' FROM strings"),
    "prefix");
  RequireIdentityFunction(
    PlanIdentityFunctions(con, "SELECT instr(s, 'abc') = 1 FROM strings"),
    "prefix");
  con.Rollback();
}

TEST(BoundFunctionIdentityTest,
     OptimizerIntroducedConstantOrNullKeepsItsDefinition) {
  Connection con;
  con.Query("CREATE TEMP TABLE integers(i INTEGER)")->ThrowIfError();

  sdb::test::BeginStatement(*con.context);
  auto functions = PlanIdentityFunctions(con, "SELECT i * 0 FROM integers");
  auto& fun = RequireIdentityFunction(functions, "constant_or_null");
  ASSERT_TRUE(fun.return_type == LogicalType::INTEGER);
  ASSERT_TRUE(fun.arguments.size() == 2);
  con.Rollback();
}

TEST(BoundFunctionIdentityTest,
     AggregateRewritesKeepTheDefinitionOfTheAggregatesTheyIntroduce) {
  Connection con;
  con.Query("CREATE TEMP TABLE integers(g INTEGER, i INTEGER)")->ThrowIfError();
  con.Query("INSERT INTO integers VALUES (1, 1), (1, NULL), (2, 3)")
    ->ThrowIfError();

  sdb::test::BeginStatement(*con.context);
  {
    auto functions =
      PlanIdentityFunctions(con, "SELECT g, avg(i) FROM integers GROUP BY g");
    auto& count = RequireIdentityFunction(functions, "count");
    ASSERT_TRUE(count.is_aggregate);
    ASSERT_TRUE(count.return_type == LogicalType::BIGINT);
    ASSERT_TRUE(FindIdentityFunction(functions, "avg").IsValid() == false);
    ASSERT_TRUE((FindIdentityFunction(functions, "sum").IsValid() ||
                 FindIdentityFunction(functions, "sum_no_overflow").IsValid()));
  }
  {
    auto functions =
      PlanIdentityFunctions(con, "SELECT g, avg(g) FROM integers GROUP BY g");
    ASSERT_TRUE(FindIdentityFunction(functions, "count_star").IsValid());
  }
  {
    auto functions = PlanIdentityFunctions(
      con, "SELECT g, i, sum(i) FROM integers GROUP BY ROLLUP(g, i)");
    auto& combine = RequireIdentityFunction(functions, "combine_aggr");
    ASSERT_TRUE(combine.is_aggregate);
  }
  con.Rollback();
}

TEST(BoundFunctionIdentityTest, ColumnPruningKeepsTheDefinitionOfCountStar) {
  Connection con;
  con
    .Query(
      "CREATE TEMP TABLE integers AS SELECT i::INTEGER AS i FROM range(100) "
      "t(i)")
    ->ThrowIfError();

  sdb::test::BeginStatement(*con.context);
  auto functions = PlanIdentityFunctions(
    con, "SELECT 1 FROM (SELECT sum(i) FROM integers WHERE random() > 0.5) t");
  auto& count_star = RequireIdentityFunction(functions, "count_star");
  ASSERT_TRUE(count_star.is_aggregate);
  ASSERT_TRUE(count_star.return_type == LogicalType::BIGINT);
  ASSERT_TRUE(count_star.arguments.empty());
  ASSERT_TRUE(FindIdentityFunction(functions, "sum").IsValid() == false);
  con.Rollback();
}

TEST(BoundFunctionIdentityTest, AggregateReuseKeepsTheDefinitionOfCombineAggr) {
  Connection con;
  con.Query("CREATE TEMP TABLE reuse_dim(id INTEGER, label VARCHAR)")
    ->ThrowIfError();
  con
    .Query(
      "INSERT INTO reuse_dim VALUES (10, 'x'), (20, 'b'), (30, 'x'), (40, 'd')")
    ->ThrowIfError();
  con.Query("CREATE TEMP TABLE reuse_owner(k INTEGER, dim_id INTEGER)")
    ->ThrowIfError();
  con
    .Query("INSERT INTO reuse_owner VALUES (1, 10), (2, 20), (3, 30), (4, 40)")
    ->ThrowIfError();
  con.Query("CREATE TEMP TABLE reuse_fact(k INTEGER, v INTEGER, w INTEGER)")
    ->ThrowIfError();
  con
    .Query(
      "INSERT INTO reuse_fact VALUES (1, 10, 1), (1, 20, 2), (2, 5, 3), (3, "
      "40, 4), (3, 50, 5), (4, NULL, 6)")
    ->ThrowIfError();

  sdb::test::BeginStatement(*con.context);
  auto functions = PlanIdentityFunctions(
    con,
    "SELECT o.k, d.label, sum(f.v) "
    "FROM reuse_owner o JOIN reuse_dim d ON o.dim_id = d.id "
    "JOIN reuse_fact f USING (k) "
    "WHERE o.k IN (SELECT k FROM reuse_fact GROUP BY k HAVING sum(v) > 25) "
    "GROUP BY o.k, d.label");
  RequireIdentityFunction(functions, "combine_aggr");
  con.Rollback();
}

TEST(BoundFunctionIdentityTest,
     PartialAggregatePushdownKeepsTheDefinitionOfCombineAggr) {
  Connection con;
  con
    .Query(
      "CREATE TEMP TABLE fact AS SELECT i % 1000 AS dim_key, (i * 17) % 100 AS "
      "measure "
      "FROM range(100000) _(i)")
    ->ThrowIfError();
  con
    .Query(
      "CREATE TEMP TABLE dim AS SELECT i AS dim_key, (i % 7) AS d_a, (i % 11) "
      "AS "
      "d_b, "
      "(i % 13) AS d_c, (i % 17) AS d_d FROM range(1000) _(i)")
    ->ThrowIfError();
  con.Query("ANALYZE")->ThrowIfError();

  sdb::test::BeginStatement(*con.context);
  auto functions = PlanIdentityFunctions(
    con,
    "SELECT d_a, d_b, d_c, d_d, sum(measure) AS s "
    "FROM fact JOIN dim USING (dim_key) GROUP BY d_a, d_b, d_c, d_d");
  RequireIdentityFunction(functions, "combine_aggr");
  con.Rollback();
}

TEST(BoundFunctionIdentityTest,
     CompressedMaterializationKeepsItsInternalFunctionDefinitions) {
  Connection con;
  con
    .Query(
      "CREATE TEMP TABLE cm AS SELECT (i % 100) + 1000 AS a, (i % 7)::VARCHAR "
      "AS b "
      "FROM range(10000) _(i)")
    ->ThrowIfError();
  con.Query("ANALYZE")->ThrowIfError();

  sdb::test::BeginStatement(*con.context);
  auto functions =
    PlanIdentityFunctions(con, "SELECT a, b, count(*) FROM cm GROUP BY a, b");
  idx_t compression_functions = 0;
  for (auto& fun : functions) {
    if (!IsInternalCompressionFunction(fun.name)) {
      continue;
    }
    compression_functions++;
    EXPECT_EQ(fun.definition, fun.name);
  }
  ASSERT_TRUE(compression_functions > 0);
  RequireIdentityFunction(functions, "count_star");
  con.Rollback();
}

TEST(BoundFunctionIdentityTest,
     JoinFilterPushdownKeepsTheDefinitionOfMinAndMax) {
  Connection con;
  con
    .Query(
      "CREATE TEMP TABLE big AS SELECT i::INTEGER AS k FROM range(100000) t(i)")
    ->ThrowIfError();
  con
    .Query(
      "CREATE TEMP TABLE small AS SELECT (i * 7)::INTEGER AS k FROM range(50) "
      "t(i)")
    ->ThrowIfError();

  sdb::test::BeginStatement(*con.context);
  auto plan =
    OptimizeIdentityQuery(con, "SELECT count(*) FROM big JOIN small USING (k)");

  std::vector<BoundFunctionInfo> functions;
  CollectJoinFilterAggregates(*plan, functions);
  auto& min_function = RequireIdentityFunction(functions, "min");
  ASSERT_TRUE(min_function.is_aggregate);
  RequireIdentityFunction(functions, "max");
  con.Rollback();
}

TEST(BoundFunctionIdentityTest, PlannerIntroducedRowNumberKeepsItsDefinition) {
  Connection con;
  con
    .Query(
      "CREATE TEMP TABLE t AS SELECT i::INTEGER AS v, (i % 5)::INTEGER AS g "
      "FROM "
      "range(50) x(i)")
    ->ThrowIfError();

  sdb::test::BeginStatement(*con.context);
  for (auto& query : std::vector<std::string>{
         "SELECT * FROM range(3) WITH ORDINALITY",
         "SELECT v, (SELECT g FROM t x WHERE x.v = t.v LIMIT 1) FROM t",
         "SELECT v FROM t UNION SELECT v FROM t"}) {
    SCOPED_TRACE(query);
    auto functions = PlanIdentityFunctions(con, query);
    if (!FindIdentityFunction(functions, "row_number").IsValid()) {
      continue;
    }
    auto& row_number = RequireIdentityFunction(functions, "row_number");
    ASSERT_TRUE(!row_number.is_aggregate);
    ASSERT_TRUE(row_number.return_type == LogicalType::BIGINT);
  }
  RequireIdentityFunction(
    PlanIdentityFunctions(con, "SELECT * FROM range(3) WITH ORDINALITY"),
    "row_number");
  con.Rollback();
}

TEST(BoundFunctionIdentityTest, SpecializingABoundAggregateKeepsItsDefinition) {
  Connection con;
  con
    .Query(
      "CREATE TEMP TABLE t AS SELECT i::INTEGER AS v, (i * 1.5)::DECIMAL(10,2) "
      "AS "
      "d, "
      "(i % 5)::VARCHAR AS s FROM range(50) x(i)")
    ->ThrowIfError();

  sdb::test::BeginStatement(*con.context);
  for (auto& entry : std::vector<std::pair<std::string, std::string>>{
         {"SELECT sum(v) FROM t WHERE v%2=0", "sum"},
         {"SELECT min(v) FROM t WHERE v%2=0", "min"},
         {"SELECT max(v) FROM t WHERE v%2=0", "max"},
         {"SELECT quantile(v, 0.5) FROM t", "quantile_disc"},
         {"SELECT first(v) FROM t", "first"},
         {"SELECT arg_min(v, d) FROM t", "arg_min"}}) {
    SCOPED_TRACE(entry.first);
    auto functions = PlanIdentityFunctions(con, entry.first);
    ASSERT_TRUE(
      FindIdentityFunction(functions, Identifier(entry.second)).IsValid())
      << OptimizeIdentityQuery(con, entry.first)->ToString();
    RequireIdentityFunction(functions, Identifier(entry.second));
  }
  con.Rollback();
}

}  // namespace
}  // namespace duckdb
