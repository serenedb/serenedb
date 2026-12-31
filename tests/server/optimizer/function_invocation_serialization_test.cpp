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

#include <absl/cleanup/cleanup.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "server/function/scalar/compressed_materialization/utils.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/optimizer/remove_unused_columns.hpp"
#include "server/parser/parser.hpp"
#include "server/parser/statement/logical_plan.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/secure_view.hpp"
#include "server/planner/operator/visitor.hpp"
#include "server/planner/operator/window.hpp"
#include "server/planner/planner.hpp"
#include "server/session/connection.hpp"
#include "tests/server/check_result.hpp"
#include "tests/server/engine_context.hpp"
#include "tests/server/test_functions.hpp"

namespace duckdb {

using irs::utils::downCast;

namespace {

struct ScanBindData : TableFunctionData {
  explicit ScanBindData(Value value) : value(std::move(value)) {}
  Value value;

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<ScanBindData>(value);
  }
};

static void CompareSerialized(const LogicalOperator& original,
                              const LogicalOperator& copy) {
  MemoryStream before;
  MemoryStream after;
  BinarySerializer::Serialize(original, before);
  BinarySerializer::Serialize(copy, after);
  ASSERT_EQ(before.GetPosition(), after.GetPosition());
  EXPECT_EQ(std::string_view(const_char_ptr_cast(before.GetData()),
                             before.GetPosition()),
            std::string_view(const_char_ptr_cast(after.GetData()),
                             after.GetPosition()));
}

TEST(FunctionInvocationSerializationTest,
     TableFunctionsRetainInvocationInputsWithoutRebinding) {
  for (const bool serialize : {false, true}) {
    SCOPED_TRACE(serialize);
    TableFunction function("rebind_inputs", {LogicalType::VARCHAR}, nullptr);
    if (serialize) {
      function.serialize = [](Serializer&, const optional_ptr<FunctionData>,
                              const BoundTableFunction&) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("This scan cannot serialize its bind data"));
      };
    }
    LogicalGet get(TableIndex(0), BoundTableFunction(function),
                   std::make_unique<ScanBindData>(Value::INTEGER(42)),
                   {LogicalType::BIGINT}, {Identifier("result")});
    get.parameters = {Value("scan_source")};
    get.named_parameters["option"] = Value::INTEGER(42);
    get.input_table_types = {LogicalType::BIGINT};
    get.input_table_names = {Identifier("input_column")};

    auto copy = get.Copy();
    ASSERT_TRUE(copy);
    auto& copied_get = downCast<LogicalGet>(*copy);
    ASSERT_TRUE(copied_get.bind_data);
    ASSERT_NE(copied_get.bind_data.get(), get.bind_data.get());
    EXPECT_EQ(copied_get.parameters, get.parameters);
    EXPECT_EQ(copied_get.named_parameters, get.named_parameters);
    EXPECT_EQ(copied_get.input_table_types, get.input_table_types);
    EXPECT_EQ(copied_get.input_table_names, get.input_table_names);
    if (!serialize) {
      CompareSerialized(get, *copy);
    }
  }
}

static void ScanSerialize(Serializer& serializer,
                          const optional_ptr<FunctionData> data,
                          const BoundTableFunction&) {
  serializer.WriteProperty(100, "value", downCast<ScanBindData>(*data).value);
}

TEST(FunctionInvocationSerializationTest,
     TableFunctionBindDataSurvivesRemovalOfItsSerializeCallback) {
  TableFunction function("retain_bind_data", {}, nullptr);
  function.serialize = ScanSerialize;
  LogicalGet get(TableIndex(0), BoundTableFunction(function),
                 std::make_unique<ScanBindData>(Value::INTEGER(42)),
                 {LogicalType::BIGINT}, {Identifier("result")});
  for (const bool serialize : {true, false}) {
    SCOPED_TRACE(serialize);
    if (!serialize) {
      get.function.serialize = nullptr;
    }
    auto copy = get.Copy();
    ASSERT_TRUE(copy);
    auto& copied_get = downCast<LogicalGet>(*copy);
    ASSERT_TRUE(copied_get.bind_data);
    ASSERT_EQ(copied_get.function.serialize, get.function.serialize);
    EXPECT_EQ(downCast<ScanBindData>(*copied_get.bind_data).value,
              Value::INTEGER(42));
    CompareSerialized(get, *copy);
  }
}

TEST(FunctionInvocationSerializationTest,
     CurrentListSerializationPreservesBoundOrderingAcrossRepeatedCopies) {
  Connection connection;
  connection
    .Query(
      "SET SESSION threads=1; SET SESSION enable_optimizer=false; "
      "CREATE TEMP TABLE ordering_input(l VARCHAR[]); "
      "INSERT INTO ordering_input VALUES (['a','B',NULL,'a']),([]),(NULL)")
    ->ThrowIfError();
  sdb::test::BeginStatement(*connection.context);
  for (const bool optimize : {false, true}) {
    SCOPED_TRACE(optimize);
    connection
      .Query(
        "SET SESSION default_collation='nocase'; SET SESSION "
        "default_order='ASC'; "
        "SET SESSION default_null_order='NULLS FIRST'")
      ->ThrowIfError();
    Parser parser(*connection.context);
    parser.ParseQuery(
      "SELECT list_sort(l), list_sort(l, 'DESC'), "
      "list_sort(l, 'DESC', 'NULLS LAST'), list_reverse_sort(l), "
      "list_reverse_sort(l, 'NULLS LAST'), list_grade_up(l), "
      "list_grade_up(l, 'DESC'), list_grade_up(l, 'DESC', 'NULLS LAST') "
      "FROM ordering_input");
    Planner planner(*connection.context);
    planner.CreatePlan(std::move(parser.statements[0]));
    if (optimize) {
      planner.plan->ResolveOperatorTypes();
      Optimizer optimizer(*planner.binder, *connection.context);
      planner.plan = optimizer.Optimize(std::move(planner.plan));
    }
    auto before = planner.plan->Copy();
    ASSERT_TRUE(before);
    before->ResolveOperatorTypes();
    auto expected = connection.Query(
      std::make_unique<LogicalPlanStatement>(std::move(before)));
    expected->ThrowIfError();
    connection
      .Query(
        "SET SESSION default_collation=''; SET SESSION default_order='DESC'; "
        "SET SESSION default_null_order='NULLS LAST'")
      ->ThrowIfError();
    auto first = planner.plan->Copy();
    ASSERT_TRUE(first);
    auto plan = first->Copy();
    ASSERT_TRUE(plan);
    CompareSerialized(*first, *plan);
    plan->ResolveOperatorTypes();
    auto actual =
      connection.Query(std::make_unique<LogicalPlanStatement>(std::move(plan)));
    test::CheckRows(*actual, *expected);
  }
  connection.Rollback();
}

static std::unique_ptr<LogicalOperator> PlanAndOptimize(
  Connection& connection, const std::string& sql) {
  Parser parser(*connection.context);
  parser.ParseQuery(sql);
  Planner planner(*connection.context);
  planner.CreatePlan(std::move(parser.statements[0]));
  planner.plan->ResolveOperatorTypes();
  Optimizer optimizer(*planner.binder, *connection.context);
  auto plan = optimizer.Optimize(std::move(planner.plan));
  plan->ResolveOperatorTypes();
  return plan;
}

static void CheckCompressionOrigins(ClientContext& context,
                                    LogicalOperator& plan,
                                    std::vector<bool>& seen) {
  LogicalOperatorVisitor::EnumerateExpressions(
    plan, [&](std::unique_ptr<Expression>* root) {
      ExpressionIterator::VisitExpression<BoundFunctionExpression>(
        **root, [&](const BoundFunctionExpression& expression) {
          seen[idx_t(CMUtils::GetExpressionType(expression))] = true;
          MemoryStream stream(Allocator::Get(context));
          BinarySerializer::Serialize(expression, stream);
          stream.Rewind();
          auto native = expression.Copy();
          ASSERT_TRUE(native);
          EXPECT_EQ(CMUtils::GetExpressionType(*native),
                    CMUtils::GetExpressionType(expression));
          BinaryDeserializer deserializer{stream};
          deserializer.Set<ClientContext&>(context);
          auto copy = deserializer.Deserialize<Expression>();
          ASSERT_TRUE(CMUtils::GetExpressionType(
                        downCast<BoundFunctionExpression>(*copy)) ==
                      CMUtils::GetExpressionType(expression));
        });
    });
  for (auto& child : plan.children) {
    CheckCompressionOrigins(context, *child, seen);
  }
}

TEST(
  FunctionInvocationSerializationTest,
  CompressedMaterializationFunctionsRetainTheirIdentityAcrossCopiesAndSerialization) {
  Connection connection;
  connection
    .Query(
      "SET SESSION threads=1; CREATE TEMP TABLE compression_input AS "
      "SELECT i::BIGINT i, i::VARCHAR s FROM range(100) r(i)")
    ->ThrowIfError();
  sdb::test::BeginStatement(*connection.context);
  std::vector<bool> seen(4, false);
  for (const auto& sql :
       {"SELECT i, count(*) FROM compression_input GROUP BY i",
        "SELECT s, count(*) FROM compression_input GROUP BY s",
        "SELECT upper(s) FROM compression_input"}) {
    auto plan = PlanAndOptimize(connection, sql);
    CheckCompressionOrigins(*connection.context, *plan, seen);
  }
  for (auto found : seen) {
    ASSERT_TRUE(found);
  }
  connection.Rollback();
}

static optional_ptr<LogicalSecureView> FindSecureView(LogicalOperator& op) {
  if (op.type == LogicalOperatorType::LOGICAL_SECURE_VIEW) {
    return downCast<LogicalSecureView>(op);
  }
  for (auto& child : op.children) {
    auto view = FindSecureView(*child);
    if (view) {
      return view;
    }
  }
  return nullptr;
}

TEST(
  FunctionInvocationSerializationTest,
  SecureViewCallerPredicatesRetainSourcePositionsAcrossPruningAndSerialization) {
  Connection connection;
  connection
    .Query(
      "CREATE TEMP TABLE filter_input(i INTEGER, p VARCHAR); "
      "INSERT INTO filter_input VALUES (1,'a'),(2,'b'),(NULL,'n'),(1,'a'); "
      "CREATE SECURE VIEW filter_view AS SELECT * FROM filter_input")
    ->ThrowIfError();
  sdb::test::BeginStatement(*connection.context);
  auto plan = PlanAndOptimize(connection,
                              "SELECT p FROM filter_view WHERE i=1 ORDER BY p");
  for (idx_t copy = 0; copy < 2; copy++) {
    auto view = FindSecureView(*plan);
    ASSERT_TRUE(view);
    ASSERT_TRUE(view->source_filters.size() == 1);
    ASSERT_TRUE(view->source_filters.size() == view->pushed_filters.size());
    ASSERT_TRUE(view->source_filters[0]);
    idx_t references = 0;
    ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
      *view->source_filters[0], [&](const BoundColumnRefExpression& ref) {
        ASSERT_TRUE(ref.Depth() == 0);
        ASSERT_TRUE(ref.Binding() ==
                    ColumnBinding(TableIndex(0), ProjectionIndex(0)));
        references++;
      });
    ASSERT_TRUE(references == 1);
    plan = plan->Copy();
    ASSERT_TRUE(plan);
    plan->ResolveOperatorTypes();
  }
  connection.Query("SET SESSION enable_optimizer=false")->ThrowIfError();
  connection.Query(std::make_unique<LogicalPlanStatement>(std::move(plan)))
    ->ThrowIfError();
  connection.Rollback();
}

TEST(FunctionInvocationSerializationTest,
     SecureViewSourcePositionsSurviveWindowColumnPruning) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  for (idx_t retained_window = 0; retained_window < 2; retained_window++) {
    SCOPED_TRACE(retained_window);
    Parser parser(*connection.context);
    parser.ParseQuery("SELECT row_number() OVER (), rank() OVER ()");
    Planner planner(*connection.context);
    planner.CreatePlan(std::move(parser.statements[0]));
    planner.plan->ResolveOperatorTypes();
    auto window = std::move(planner.plan->children[0]);
    ASSERT_TRUE(window->type == LogicalOperatorType::LOGICAL_WINDOW);
    ASSERT_TRUE(window->expressions.size() == 2);
    auto bindings = window->GetColumnBindings();
    auto types = window->types;
    auto source_position = bindings.size() - 2 + retained_window;
    std::vector<std::unique_ptr<Expression>> outputs;
    outputs.push_back(std::make_unique<BoundColumnRefExpression>(
      types[source_position], bindings[source_position]));
    std::unique_ptr<LogicalOperator> plan = std::make_unique<LogicalProjection>(
      planner.binder->GenerateTableIndex(), std::move(outputs));
    plan->children.push_back(std::make_unique<LogicalSecureView>(
      "window_view", QualifiedName("memory", "main", "window_view"), types,
      nullptr, std::move(window)));
    Optimizer optimizer(*planner.binder, *connection.context);
    RemoveUnusedColumns remove(optimizer);
    remove.VisitOperator(plan);
    plan->ResolveOperatorTypes();
    for (idx_t copy = 0; copy < 2; copy++) {
      auto view = FindSecureView(*plan);
      ASSERT_TRUE(view);
      ASSERT_TRUE(view->children[0]->type ==
                  LogicalOperatorType::LOGICAL_WINDOW);
      ASSERT_TRUE(view->children[0]->expressions.size() == 1);
      auto selected =
        downCast<BoundColumnRefExpression>(*plan->expressions[0]).Binding();
      idx_t matches = 0;
      for (idx_t i = 0; i < view->output_bindings.size(); i++) {
        if (view->output_bindings[i] != selected) {
          continue;
        }
        auto& source =
          downCast<BoundColumnRefExpression>(*view->output_expressions[i]);
        ASSERT_TRUE(
          source.Binding() ==
          ColumnBinding(TableIndex(0), ProjectionIndex(source_position)));
        matches++;
      }
      ASSERT_TRUE(matches == 1);
      plan = plan->Copy();
      ASSERT_TRUE(plan);
      plan->ResolveOperatorTypes();
    }
  }
  connection.Rollback();
}

TEST(FunctionInvocationSerializationTest,
     CatalogFunctionQualificationSurvivesPlanCopies) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  auto& context = *connection.context;
  const std::string sql =
    "SELECT pg_catalog.abs(i), pg_catalog.min(i) OVER (), "
    "pg_catalog.row_number() OVER () FROM pg_catalog.range(3) r(i)";
  Parser parser(context);
  parser.ParseQuery(sql);
  Planner planner(context);
  planner.CreatePlan(std::move(parser.statements[0]));
  auto first = planner.plan->Copy();
  ASSERT_TRUE(first);
  auto copy = first->Copy();
  ASSERT_TRUE(copy);
  CompareSerialized(*first, *copy);
  copy->ResolveOperatorTypes();
  connection.Query(std::make_unique<LogicalPlanStatement>(std::move(copy)))
    ->ThrowIfError();
  connection.Rollback();
}

static idx_t CheckAggregateCopies(ClientContext& context,
                                  const LogicalOperator& plan) {
  idx_t checked = 0;
  if (plan.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
    for (const auto& aggregate : plan.expressions) {
      MemoryStream stream(Allocator::Get(context));
      BinarySerializer::Serialize(*aggregate, stream);
      stream.Rewind();
      BinaryDeserializer deserializer{stream};
      deserializer.Set<ClientContext&>(context);
      const auto copy = deserializer.Deserialize<Expression>();
      EXPECT_TRUE(copy->Equals(*aggregate));
      ++checked;
    }
  }
  for (const auto& child : plan.children) {
    checked += CheckAggregateCopies(context, *child);
  }
  return checked;
}

TEST(FunctionInvocationSerializationTest,
     PercentilesOfEveryTypeSurviveSerialization) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  auto& context = *connection.context;
  for (const auto* aggregate : {
         "approx_quantile(v, 0.5)",
         "approx_quantile(v, [0.9, 0.1])",
         "approx_quantile(v::DECIMAL(18, 2), 0.5)",
         "approx_quantile(v::DECIMAL(38, 2), [0.9, 0.1])",
         "reservoir_quantile(v)",
         "reservoir_quantile(v, [0.9, 0.1], 100)",
         "reservoir_quantile(v::DECIMAL(4, 2), 0.5)",
         "reservoir_quantile(v::DECIMAL(9, 2), [0.9, 0.1], 100)",
         "quantile_disc(v, 0.5)",
         "quantile_disc(v::UBIGINT, -0.5)",
         "quantile_disc(v::VARCHAR, [0.9, 0.1])",
         "quantile_disc(v::DECIMAL(9, 2), [0.9])",
         "quantile_cont(v, 0.5)",
         "quantile_cont(v, [-0.9, -0.1])",
         "quantile_cont(v::DECIMAL(4, 2), 0.5)",
         "quantile_cont(v::DECIMAL(38, 2), [0.9, 0.1])",
         "median(v)",
         "median(v::VARCHAR)",
         "median(v::DECIMAL(18, 2))",
         "mad(v)",
         "mad(v::DECIMAL(9, 2))",
       }) {
    SCOPED_TRACE(aggregate);
    Parser parser(context);
    parser.ParseQuery(std::string("SELECT ") + aggregate +
                      " FROM (VALUES (1), (2)) t(v)");
    Planner planner(context);
    planner.CreatePlan(std::move(parser.statements[0]));
    EXPECT_EQ(CheckAggregateCopies(context, *planner.plan), 1);
  }
  connection.Rollback();
}

TEST(FunctionInvocationSerializationTest,
     CustomScanSerializationRetainsInvocationInputs) {
  Connection connection;
  const auto file = testing::TempDir() + "/retained_scan_arguments_" +
                    std::to_string(getpid()) + ".parquet";
  absl::Cleanup cleanup = [&] { std::filesystem::remove(file); };
  connection
    .Query("COPY (SELECT 42 AS i) TO " + Value(file).ToSQLString() +
           " (FORMAT PARQUET)")
    ->ThrowIfError();
  sdb::test::BeginStatement(*connection.context);
  auto plan = PlanAndOptimize(connection, "SELECT * FROM read_parquet(" +
                                            Value(file).ToSQLString() +
                                            ", filename := true)");
  std::function<void(LogicalOperator&)> check = [&](LogicalOperator& op) {
    if (op.type == LogicalOperatorType::LOGICAL_GET) {
      auto& get = downCast<LogicalGet>(op);
      ASSERT_EQ(get.parameters.size(), 1);
      ASSERT_TRUE(get.parameters[0] == Value(file));
      ASSERT_TRUE(get.named_parameters.at("filename") == Value::BOOLEAN(true));
    }
    for (auto& child : op.children) {
      check(*child);
    }
  };
  check(*plan);
  for (idx_t i = 0; i < 2; i++) {
    plan = plan->Copy();
    ASSERT_TRUE(plan);
    check(*plan);
  }
  connection.Rollback();
}

static std::unique_ptr<FunctionData> KeywordScanBind(
  ClientContext&, TableFunctionBindInput& input,
  std::vector<LogicalType>& types, std::vector<Identifier>& names) {
  auto& signature = input.table_function.GetSignature();
  const auto param_idx = signature.GetParameterIndexByName("opt");
  const auto& type = signature.GetParameter(param_idx.GetIndex()).GetType();
  types.push_back(type);
  names.emplace_back("opt");
  return std::make_unique<ScanBindData>(input.named_parameters.at("opt"));
}

static void RegisterKeywordScans(BuiltinFunctions& loader) {
  for (const bool serialize : {false, true}) {
    const auto name = serialize ? "serialized_keyword_scan" : "keyword_scan";
    TableFunctionSet set(name);
    auto add = [&](FunctionSignature signature) {
      TableFunction fn(name, std::move(signature), nullptr, KeywordScanBind);
      if (serialize) {
        fn.serialize = ScanSerialize;
      }
      set.AddFunction(std::move(fn));
    };
    add(FunctionSignature().AddKeywordOnly("opt", LogicalType::INTEGER));
    add(FunctionSignature()
          .AddParameter(LogicalType::VARCHAR)
          .AddKeywordOnly("opt", LogicalType::DOUBLE,
                          Value(LogicalType::DOUBLE)));
    add(FunctionSignature()
          .AddParameter(LogicalType::VARCHAR)
          .AddKeywordOnly("opt", LogicalType::DATE, Value(LogicalType::DATE)));
    loader.AddFunction(std::move(set));
  }
  loader.AddFunction(TableFunction(
    "default_keyword_scan",
    FunctionSignature()
      .AddParameter(LogicalType::VARCHAR)
      .AddKeywordOnly("opt", LogicalType::DOUBLE, Value::DOUBLE(7)),
    nullptr, KeywordScanBind));
}
SDB_TEST_FUNCTIONS kKeywordScans{"KeywordScans", &RegisterKeywordScans};

static void CheckKeywordScan(ClientContext& context, const std::string& sql,
                             const Value& expected) {
  SCOPED_TRACE(sql);
  Parser parser(context);
  parser.ParseQuery(sql);
  Planner planner(context);
  planner.CreatePlan(std::move(parser.statements[0]));
  auto* op = planner.plan.get();
  while (op->type != LogicalOperatorType::LOGICAL_GET) {
    ASSERT_EQ(op->children.size(), 1);
    op = op->children[0].get();
  }
  auto& get = downCast<LogicalGet>(*op);
  ASSERT_EQ(get.returned_types, std::vector<LogicalType>{expected.type()});
  ASSERT_TRUE(Value::NotDistinctFrom(get.named_parameters.at("opt"), expected));

  auto copy = get.Copy();
  ASSERT_TRUE(copy);
  auto& copied_get = downCast<LogicalGet>(*copy);
  EXPECT_EQ(copied_get.function.GetDefinition(), get.function.GetDefinition());
  EXPECT_EQ(copied_get.function.GetArguments(), get.function.GetArguments());
  EXPECT_EQ(copied_get.function.GetNamedArguments(),
            get.function.GetNamedArguments());
  EXPECT_EQ(copied_get.returned_types, get.returned_types);
  ASSERT_TRUE(copied_get.bind_data);
  EXPECT_TRUE(
    Value::NotDistinctFrom(copied_get.named_parameters.at("opt"), expected));
  EXPECT_TRUE(Value::NotDistinctFrom(
    downCast<ScanBindData>(*copied_get.bind_data).value, expected));
  CompareSerialized(get, *copy);
}

TEST(FunctionInvocationSerializationTest,
     TableFunctionOverloadsSelectedByNamedArgumentsSurviveCopies) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  auto& context = *connection.context;
  for (const auto* name : {"keyword_scan", "serialized_keyword_scan"}) {
    const std::string query = std::string("SELECT * FROM ") + name;
    CheckKeywordScan(context, query + "(opt := 42)", Value::INTEGER(42));
    CheckKeywordScan(context, query + "('a', opt := 1.5)", Value::DOUBLE(1.5));
    CheckKeywordScan(context, query + "('a', opt := DATE '2024-01-02')",
                     Value::DATE(Date::FromDate(2024, 1, 2)));
  }
  connection.Rollback();
}

TEST(FunctionInvocationSerializationTest, TableFunctionDefaultsSurviveCopies) {
  Connection connection;
  sdb::test::BeginStatement(*connection.context);
  auto& context = *connection.context;
  CheckKeywordScan(context, "SELECT * FROM default_keyword_scan('a')",
                   Value::DOUBLE(7));
  CheckKeywordScan(context,
                   "SELECT * FROM default_keyword_scan('a', opt := NULL)",
                   Value(LogicalType::DOUBLE));
  CheckKeywordScan(context, "SELECT * FROM default_keyword_scan('a', opt := 1)",
                   Value::DOUBLE(1));
  connection.Rollback();
}

}  // namespace
}  // namespace duckdb
