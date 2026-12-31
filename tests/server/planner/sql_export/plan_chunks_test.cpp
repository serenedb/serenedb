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

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/execution/projection/projection.hpp"
#include "server/function/binder.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar_function.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/statement/logical_plan.hpp"
#include "server/parser/statement/select.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/operator/column_data_get.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/cross_product.hpp"
#include "server/planner/operator/limit.hpp"
#include "server/planner/operator/order.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/sql_export/helpers.hpp"
#include "server/planner/sql_export/plan_exporter.hpp"
#include "server/session/connection.hpp"
#include "tests/server/check_result.hpp"
#include "tests/server/engine_context.hpp"
#include "tests/server/planner/sql_export/plan.hpp"
#include "tests/server/planner/sql_export/query.hpp"
#include "tests/server/test_functions.hpp"

namespace duckdb::plan_test {

static std::unique_ptr<ColumnDataCollection> MakeChunks(
  const std::vector<LogicalType>& types, idx_t rows, const auto& value,
  idx_t split = 0) {
  auto make_part = [&](idx_t begin, idx_t end) {
    auto part = std::make_unique<ColumnDataCollection>(
      Allocator::DefaultAllocator(), types);
    DataChunk chunk;
    part->InitializeScanChunk(chunk);
    while (begin < end) {
      chunk.Reset();
      const auto count = std::min<idx_t>(end - begin, STANDARD_VECTOR_SIZE);
      for (idx_t row = 0; row < count; ++row) {
        for (idx_t col = 0; col < types.size(); ++col) {
          chunk.data[col].SetValue(row, value(col, begin + row));
        }
      }
      chunk.SetChildCardinality(count);
      part->Append(chunk);
      begin += count;
    }
    return part;
  };
  auto result = make_part(0, split ? split : rows);
  if (split) {
    auto second = make_part(split, rows);
    result->Combine(*second);
  }
  return result;
}

static std::unique_ptr<ColumnDataCollection> BigIntRange(idx_t rows,
                                                         idx_t split = 0,
                                                         int64_t start = 0) {
  return MakeChunks(
    {LogicalType::BIGINT}, rows,
    [start](idx_t, idx_t row) {
      return Value::BIGINT(start + NumericCast<int64_t>(row));
    },
    split);
}

class SQLExportOpaqueProjection : public SQLExportExtensionOperator {
 public:
  explicit SQLExportOpaqueProjection(
    std::vector<std::unique_ptr<Expression>> physical_expressions_p)
    : SQLExportExtensionOperator(
        "sql_export_opaque_projection",
        {ColumnBinding(TableIndex(2001), ProjectionIndex(0)),
         ColumnBinding(TableIndex(2001), ProjectionIndex(1)),
         ColumnBinding(TableIndex(2001), ProjectionIndex(2))},
        {LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT},
        {TableIndex(2001)}),
      physical_expressions(std::move(physical_expressions_p)) {}

  PhysicalOperator& CreatePlan(ClientContext&,
                               PhysicalPlanGenerator& planner) final {
    auto& child = planner.CreatePlan(*children[0]);
    std::vector<std::unique_ptr<Expression>> projection;
    projection.push_back(
      std::make_unique<BoundReferenceExpression>(LogicalType::BIGINT, 0));
    for (auto& expression : physical_expressions) {
      projection.push_back(expression->Copy());
    }
    auto& result = planner.Make<PhysicalProjection>(
      types, std::move(projection), estimated_cardinality);
    result.children.push_back(child);
    return result;
  }

 private:
  std::vector<std::unique_ptr<Expression>> physical_expressions;
};

static std::atomic<int64_t> values_counter{0};

void SQLExportValuesNext(DataChunk& args, ExpressionState&, Vector& result) {
  auto writer = FlatVector::Writer<int64_t>(result, args.size());
  for (idx_t i = 0; i < args.size(); i++) {
    writer.WriteValue(++values_counter);
  }
}

void SQLExportValuesPeek(DataChunk& args, ExpressionState&, Vector& result) {
  auto writer = FlatVector::Writer<int64_t>(result, args.size());
  for (idx_t i = 0; i < args.size(); i++) {
    writer.WriteValue(values_counter.load());
  }
}

void RegisterValuesCounter(BuiltinFunctions& loader) {
  ScalarFunction next("sql_export_values_next", {}, LogicalType::BIGINT,
                      SQLExportValuesNext);
  next.SetVolatile();
  loader.AddFunction(std::move(next));
  ScalarFunction peek("sql_export_values_peek", {}, LogicalType::BIGINT,
                      SQLExportValuesPeek);
  peek.SetVolatile();
  loader.AddFunction(std::move(peek));
}
SDB_TEST_FUNCTIONS kValuesCounter{"values counter", &RegisterValuesCounter};

static std::vector<std::unique_ptr<Expression>> Counters(
  ClientContext& context) {
  FunctionBinder binder(context);
  std::vector<std::unique_ptr<Expression>> result;
  for (auto name : {"sql_export_values_next", "sql_export_values_peek"}) {
    result.push_back(binder.BindScalarFunction(name, {}));
  }
  return result;
}

static std::unique_ptr<LogicalOperator> OrderValues(
  std::unique_ptr<LogicalOperator> child) {
  std::vector<BoundOrderByNode> orders;
  auto bindings = child->GetColumnBindings();
  for (idx_t i = 0; i < bindings.size(); i++) {
    orders.emplace_back(
      OrderType::ASCENDING, OrderByNullType::NULLS_LAST,
      std::make_unique<BoundColumnRefExpression>(child->types[i], bindings[i]));
  }
  auto order = std::make_unique<LogicalOrder>(std::move(orders));
  order->children.push_back(std::move(child));
  order->ResolveOperatorTypes();
  return std::move(order);
}

TEST(SqlExportPlanChunksTest, CopiesOwnedChunkDataAndSelectedColumns) {
  Connection connection;
  connection.Query("SET SESSION preserve_insertion_order=true")->ThrowIfError();
  for (idx_t rows : {0, 5, 4097}) {
    for (bool use_copy : {false, true}) {
      SCOPED_TRACE(rows);
      SCOPED_TRACE(use_copy);
      const std::vector<LogicalType> types{
        LogicalType::SMALLINT, LogicalType::LIST(LogicalType::BIGINT),
        LogicalType::VARCHAR};
      auto collection = MakeChunks(types, rows, [&](idx_t col, idx_t row) {
        if (col == 0) {
          return Value::SMALLINT(NumericCast<int16_t>(row));
        }
        if (col == 1 && row % 3) {
          return Value::LIST(LogicalType::BIGINT,
                             {Value::BIGINT(NumericCast<int64_t>(row)),
                              Value(LogicalType::BIGINT)});
        }
        return col == 2 && row % 2 ? Value("a'b") : Value(types[col]);
      });
      sdb::test::BeginStatement(*connection.context);
      auto get = std::make_unique<LogicalColumnDataGet>(TableIndex(1001), types,
                                                        std::move(collection));
      get->SetColumnIds({2, 0, 2, 1});
      std::unique_ptr<LogicalOperator> plan = std::move(get);
      if (use_copy) {
        plan = plan->Copy();
        ASSERT_TRUE(plan);
        plan->ResolveOperatorTypes();
      }
      auto exported =
        LogicalPlanSQLExporter::Export(*connection.context, *plan);
      ASSERT_TRUE(exported.IsSuccess());
      auto text = exported.GetValue().query->ToString();
      auto statement = std::make_unique<SelectStatement>();
      statement->node = std::move(exported.GetValue().query);
      connection.Query("SET SESSION enable_optimizer=false")->ThrowIfError();
      auto direct = connection.Query(
        std::make_unique<LogicalPlanStatement>(std::move(plan)));
      connection.Query("SET SESSION enable_optimizer=true")->ThrowIfError();
      auto generated = connection.Query(text);
      auto ast = connection.Query(std::move(statement));
      direct->ThrowIfError();
      generated->ThrowIfError();
      ast->ThrowIfError();
      ASSERT_TRUE(direct->RowCount() == rows);
      ASSERT_TRUE(generated->GetTypes() == direct->GetTypes());
      ASSERT_TRUE(ast->GetTypes() == direct->GetTypes());
      ASSERT_TRUE(SQLExportRows(*generated, true) ==
                  SQLExportRows(*direct, true));
      ASSERT_TRUE(SQLExportRows(*ast, true) == SQLExportRows(*direct, true));
      connection.Rollback();
    }
  }
  auto collection = BigIntRange(1, 0, 42);
  sdb::test::BeginStatement(*connection.context);
  auto borrowed = std::make_unique<LogicalColumnDataGet>(
    TableIndex(1002), collection->Types(), *collection);
  auto exported =
    LogicalPlanSQLExporter::Export(*connection.context, *borrowed);
  RequirePlanExportIssue(exported,
                         LogicalPlanVerificationIssueCode::UNSUPPORTED_SOURCE);
  ASSERT_TRUE(exported.GetIssues()[0].construct->function->name ==
              "logical_source");
  ASSERT_TRUE(exported.GetIssues()[0].facts.size() == 1);
  ASSERT_TRUE((exported.GetIssues()[0].facts[0] ==
               std::pair<std::string, Value>{
                 "guard", Value("borrowed_chunk_collection")}));
  auto native = connection.Query(
    std::make_unique<LogicalPlanStatement>(std::move(borrowed)));
  native->ThrowIfError();
  ASSERT_TRUE(native->Collection().GetValue(0, 0) == Value::BIGINT(42));
  connection.Rollback();
}

TEST(SqlExportPlanChunksTest,
     OwnedChunkExportPreservesObservableExecutionGroups) {
  for (idx_t count : std::vector<idx_t>{1, STANDARD_VECTOR_SIZE}) {
    for (bool combined : {false, true}) {
      if (count == STANDARD_VECTOR_SIZE && !combined) {
        continue;
      }
      SCOPED_TRACE(count);
      SCOPED_TRACE(combined);

      Connection connection;
      connection.Query("SET threads=1")->ThrowIfError();
      values_counter = 0;
      auto collection = BigIntRange(count * 2, combined ? count : 0);
      ASSERT_TRUE(collection->ChunkCount() ==
                  (combined ? 2
                            : (count * 2 + STANDARD_VECTOR_SIZE - 1) /
                                STANDARD_VECTOR_SIZE));
      sdb::test::BeginStatement(*connection.context);
      auto expressions = Counters(*connection.context);
      expressions.insert(
        expressions.begin(),
        std::make_unique<BoundColumnRefExpression>(
          LogicalType::BIGINT,
          ColumnBinding(TableIndex(1000), ProjectionIndex(0))));
      std::unique_ptr<LogicalOperator> plan = PlanProjection(
        TableIndex(1001),
        std::make_unique<LogicalColumnDataGet>(
          TableIndex(1000), std::vector<LogicalType>{LogicalType::BIGINT},
          std::move(collection)),
        std::move(expressions));
      plan->ResolveOperatorTypes();
      auto exported =
        LogicalPlanSQLExporter::Export(*connection.context, *plan);
      if (combined && count == 1) {
        ASSERT_TRUE(exported.HasError());
        plan = OrderValues(std::move(plan));
        auto ordered =
          LogicalPlanSQLExporter::Export(*connection.context, *plan);
        ASSERT_TRUE(ordered.HasError());
        ASSERT_TRUE(*ordered.GetIssues()[0].construct ==
                    LogicalPlanVerificationConstructIdentity::ExportFeature(
                      "chunk_consumer_evaluation"));
      }
      connection.Query("SET SESSION enable_optimizer=false")->ThrowIfError();
      values_counter = 0;
      auto native = connection.Query(
        std::make_unique<LogicalPlanStatement>(std::move(plan)));
      native->ThrowIfError();
      ASSERT_TRUE(native->RowCount() == count * 2);
      ASSERT_TRUE(
        native->Collection().GetValue(2, 0) ==
        Value::BIGINT(
          combined ? count : std::min<idx_t>(count * 2, STANDARD_VECTOR_SIZE)));
      connection.Rollback();
      connection.Query("SET SESSION enable_optimizer=true")->ThrowIfError();
      if (combined && count == 1) {
        ASSERT_TRUE(exported.HasError());
        ASSERT_TRUE(*exported.GetIssues()[0].construct ==
                    LogicalPlanVerificationConstructIdentity::ExportFeature(
                      "chunk_consumer_evaluation"));
        continue;
      }
      ASSERT_TRUE(exported.IsSuccess());
      auto text = exported.GetValue().query->ToString();
      auto ast = std::make_unique<SelectStatement>();
      ast->node = std::move(exported.GetValue().query);
      for (bool direct_ast : {false, true}) {
        values_counter = 0;
        auto generated = direct_ast ? connection.Query(std::move(ast))
                                    : connection.Query(text);
        generated->ThrowIfError();
        ASSERT_TRUE(generated->RowCount() == native->RowCount());
        ASSERT_TRUE(SQLExportRows(*generated, true) ==
                    SQLExportRows(*native, true));
      }
    }
  }
}

TEST(SqlExportPlanChunksTest,
     OwnedChunkSQLExportRetainsDeliveredRowsBeforeConversionErrors) {
  for (idx_t count :
       std::vector<idx_t>{STANDARD_VECTOR_SIZE,
                          STANDARD_VECTOR_SIZE + STANDARD_VECTOR_SIZE / 2}) {
    Connection connection;
    connection
      .Query("SET GLOBAL threads=1; SET max_streaming_buffer_size='1b'")
      ->ThrowIfError();
    auto collection = MakeChunks(
      {LogicalType::VARCHAR}, count * 2,
      [count](idx_t, idx_t row) { return Value(row < count ? "1" : "bad"); },
      count);
    sdb::test::BeginStatement(*connection.context);
    std::vector<std::unique_ptr<Expression>> expressions;
    expressions.push_back(BoundCastExpression::AddCastToType(
      *connection.context,
      std::make_unique<BoundColumnRefExpression>(
        LogicalType::VARCHAR,
        ColumnBinding(TableIndex(1000), ProjectionIndex(0))),
      LogicalType::INTEGER));
    auto plan = PlanProjection(
      TableIndex(1001),
      std::make_unique<LogicalColumnDataGet>(
        TableIndex(1000), std::vector<LogicalType>{LogicalType::VARCHAR},
        std::move(collection)),
      std::move(expressions));
    plan->ResolveOperatorTypes();
    auto pure =
      LogicalPlanSQLExporter::Export(*connection.context, *plan->children[0]);
    ASSERT_TRUE(pure.IsSuccess());
    auto exported = LogicalPlanSQLExporter::Export(*connection.context, *plan);
    if (count == STANDARD_VECTOR_SIZE) {
      ASSERT_TRUE(exported.IsSuccess());
    } else {
      ASSERT_TRUE(exported.HasError());
      ASSERT_TRUE(*exported.GetIssues()[0].construct ==
                  LogicalPlanVerificationConstructIdentity::ExportFeature(
                    "chunk_consumer_evaluation"));
    }
    QueryParameters parameters;
    parameters.result_eagerness = ResultEagerness::AUTO;
    auto drain = [&](std::unique_ptr<QueryResult> result) {
      std::unique_ptr<QueryResultStream<>> stream;
      if (!result->HasError()) {
        stream = std::make_unique<QueryResultStream<>>(std::move(result));
      }

      while (stream && !stream->HasError()) {
        auto chunk = stream->Fetch();
        if (!chunk) {
          break;
        }
        for (idx_t row = 0; row < chunk->size(); row++) {
          ASSERT_TRUE(chunk->GetValue(0, row) == Value::INTEGER(1));
        }
      }
      ASSERT_TRUE((stream ? stream->HasError() : result->HasError()));
      ASSERT_TRUE(
        absl::StrContains((stream ? stream->GetError() : result->GetError()),
                          "Could not convert string"));
    };
    connection.Query("SET SESSION enable_optimizer=false")->ThrowIfError();
    drain(connection.Submit(
      std::make_unique<LogicalPlanStatement>(std::move(plan)), parameters));
    connection.Rollback();
    connection.Query("SET SESSION enable_optimizer=true")->ThrowIfError();
    if (count == STANDARD_VECTOR_SIZE) {
      drain(
        connection.Submit(exported.GetValue().query->ToString(), parameters));
      auto statement = std::make_unique<SelectStatement>();
      statement->node = std::move(exported.GetValue().query);
      drain(connection.Submit(std::move(statement), parameters));
    }
    auto pure_result = connection.Query(pure.GetValue().query->ToString());
    pure_result->ThrowIfError();
    ASSERT_TRUE(pure_result->RowCount() == count * 2);
    ASSERT_TRUE(pure_result->Collection().GetValue(0, count - 1) == Value("1"));
    ASSERT_TRUE(pure_result->Collection().GetValue(0, count) == Value("bad"));
  }
}

TEST(SqlExportPlanChunksTest,
     OwnedChunkSQLExportRequiresAnExplicitConsumerEvaluationContract) {
  for (bool combined : {false, true}) {
    Connection connection;
    connection.Query("SET threads=1")->ThrowIfError();
    values_counter = 0;
    auto collection = BigIntRange(2, combined ? 1 : 0);
    sdb::test::BeginStatement(*connection.context);
    auto op = std::make_unique<SQLExportOpaqueProjection>(
      Counters(*connection.context));
    op->children.push_back(std::make_unique<LogicalColumnDataGet>(
      TableIndex(2000), std::vector<LogicalType>{LogicalType::BIGINT},
      std::move(collection)));
    op->ResolveOperatorTypes();
    ASSERT_TRUE(op->expressions.empty());
    idx_t callbacks = 0;
    op->export_sql =
      [&](SQLExportExtensionOperator& input,
          LogicalPlanSQLExportContext& context,
          const LogicalPlanVerificationPath& path) -> PlanExportResult {
      auto child = context.ExportChild(
        *input.children[0],
        LogicalPlanSQLExportHelpers::PlanChildPath(path, 0));
      if (child.HasError()) {
        return PlanExportResult::Failure(child.GetIssues());
      }
      callbacks++;
      EXPECT_TRUE(input.expressions.empty());
      auto binding_context =
        LogicalPlanSQLExportHelpers::CreateBindingContext({child.GetValue()});
      auto select = std::make_unique<SelectNode>();
      auto column = binding_context.resolve_binding(
        ColumnBinding(TableIndex(2000), ProjectionIndex(0)));
      EXPECT_TRUE(column);
      select->select_list.push_back(
        std::make_unique<ColumnRefExpression>(column->names));
      for (auto name : {"sql_export_values_next", "sql_export_values_peek"}) {
        std::vector<std::unique_ptr<ParsedExpression>> arguments;
        select->select_list.push_back(std::make_unique<FunctionExpression>(
          Identifier(name), std::move(arguments)));
      }
      select->from_table = LogicalPlanSQLExportHelpers::CreateSubquery(
        std::move(child.GetValue()));
      return input.ExportQuery(std::move(select), path);
    };
    auto exported = LogicalPlanSQLExporter::Export(*connection.context, *op);
    if (combined) {
      ASSERT_TRUE(exported.HasError());
      ASSERT_TRUE(*exported.GetIssues()[0].construct ==
                  LogicalPlanVerificationConstructIdentity::ExportFeature(
                    "chunk_consumer_evaluation"));
      ASSERT_TRUE(callbacks == 0);
    } else {
      ASSERT_TRUE(exported.IsSuccess());
      ASSERT_TRUE(callbacks == 1);
    }
    connection.Query("SET SESSION enable_optimizer=false")->ThrowIfError();
    values_counter = 0;
    auto native =
      connection.Query(std::make_unique<LogicalPlanStatement>(std::move(op)));
    native->ThrowIfError();
    ASSERT_TRUE(native->RowCount() == 2);
    ASSERT_TRUE(native->Collection().GetValue(2, 0) ==
                Value::BIGINT(combined ? 1 : 2));
    connection.Rollback();
    connection.Query("SET SESSION enable_optimizer=true")->ThrowIfError();
    if (!combined) {
      auto text = exported.GetValue().query->ToString();
      auto ast = std::make_unique<SelectStatement>();
      ast->node = std::move(exported.GetValue().query);
      for (bool direct_ast : {false, true}) {
        values_counter = 0;
        auto generated = direct_ast ? connection.Query(std::move(ast))
                                    : connection.Query(text);
        generated->ThrowIfError();
        ASSERT_TRUE(SQLExportRows(*generated, true) ==
                    SQLExportRows(*native, true));
      }
    }
  }
}

TEST(SqlExportPlanChunksTest,
     OwnedChunkSQLExportAccountsForIntrinsicSINGLEJoinErrors) {
  for (idx_t count :
       std::vector<idx_t>{STANDARD_VECTOR_SIZE,
                          STANDARD_VECTOR_SIZE + STANDARD_VECTOR_SIZE / 2}) {
    for (bool combined : {false, true}) {
      SCOPED_TRACE(count);
      SCOPED_TRACE(combined);

      Connection connection;
      connection
        .Query(
          "SET GLOBAL threads=1; SET max_streaming_buffer_size='1b'; SET "
          "SESSION preserve_insertion_order=true")
        ->ThrowIfError();

      auto left = MakeChunks(
        {LogicalType::BIGINT}, count + 1,
        [count](idx_t, idx_t row) { return Value::BIGINT(row == count); },
        combined ? count : 0);
      auto right = MakeChunks({LogicalType::BIGINT}, 3, [](idx_t, idx_t row) {
        return Value::BIGINT(row != 0);
      });
      sdb::test::BeginStatement(*connection.context);
      auto join = std::make_unique<LogicalComparisonJoin>(JoinType::SINGLE);
      join->children.push_back(std::make_unique<LogicalColumnDataGet>(
        TableIndex(1001), std::vector<LogicalType>{LogicalType::BIGINT},
        std::move(left)));
      join->children.push_back(std::make_unique<LogicalColumnDataGet>(
        TableIndex(1002), std::vector<LogicalType>{LogicalType::BIGINT},
        std::move(right)));
      join->conditions.emplace_back(
        std::make_unique<BoundColumnRefExpression>(
          LogicalType::BIGINT,
          ColumnBinding(TableIndex(1001), ProjectionIndex(0))),
        std::make_unique<BoundColumnRefExpression>(
          LogicalType::BIGINT,
          ColumnBinding(TableIndex(1002), ProjectionIndex(0))),
        ExpressionType::COMPARE_EQUAL);
      join->ResolveOperatorTypes();
      ASSERT_FALSE(join->conditions[0].GetLHS().CanThrow());
      ASSERT_FALSE(join->conditions[0].GetRHS().CanThrow());
      auto keys =
        LogicalPlanSQLExporter::Export(*connection.context, *join->children[1]);
      ASSERT_TRUE(keys.IsSuccess());
      auto exported =
        LogicalPlanSQLExporter::Export(*connection.context, *join);
      bool sensitive = combined && count != STANDARD_VECTOR_SIZE;
      if (sensitive) {
        ASSERT_TRUE(exported.HasError());
        ASSERT_TRUE(*exported.GetIssues()[0].construct ==
                    LogicalPlanVerificationConstructIdentity::ExportFeature(
                      "chunk_consumer_evaluation"));
      } else {
        ASSERT_TRUE(exported.IsSuccess());
      }
      QueryParameters parameters;
      parameters.result_eagerness = ResultEagerness::AUTO;
      auto drain = [&](std::unique_ptr<QueryResult> result) {
        std::unique_ptr<QueryResultStream<>> stream;
        if (!result->HasError()) {
          stream = std::make_unique<QueryResultStream<>>(std::move(result));
        }

        idx_t rows = 0;
        while (stream && !stream->HasError()) {
          auto chunk = stream->Fetch();
          if (!chunk) {
            break;
          }
          bool equal = true;
          for (idx_t i = 0; i < chunk->size(); i++) {
            auto expected = Value::BIGINT(rows + i == count ? 1 : 0);
            equal &= chunk->GetValue(0, i) == expected &&
                     chunk->GetValue(1, i) == expected;
          }
          ASSERT_TRUE(equal);
          rows += chunk->size();
        }
        ASSERT_TRUE(stream ? stream->HasError() : result->HasError());
        ASSERT_EQ((stream ? stream->GetErrorObject() : result->GetErrorObject())
                    .errcode,
                  ERRCODE_CARDINALITY_VIOLATION);
        ASSERT_TRUE(
          absl::StrContains((stream ? stream->GetError() : result->GetError()),
                            "More than one row returned"));
        EXPECT_LE(rows, count);
      };
      connection.Query("SET SESSION enable_optimizer=false")->ThrowIfError();
      drain(connection.Submit(
        std::make_unique<LogicalPlanStatement>(std::move(join)), parameters));
      connection.Rollback();
      connection.Query("SET SESSION enable_optimizer=true")->ThrowIfError();
      if (!sensitive) {
        drain(
          connection.Submit(exported.GetValue().query->ToString(), parameters));
        auto statement = std::make_unique<SelectStatement>();
        statement->node = std::move(exported.GetValue().query);
        drain(connection.Submit(std::move(statement), parameters));
      }
      auto key_rows = connection.Query(keys.GetValue().query->ToString());
      test::CheckColumn(*key_rows, 0, {0, 1, 1});
    }
  }
}

TEST(SqlExportPlanChunksTest,
     OwnedChunkSQLExportPreservesSelectedRowsAfterACrossProduct) {
  for (bool combined : {false, true}) {
    for (idx_t consumer = 0; consumer < 3; consumer++) {
      SCOPED_TRACE(combined);
      SCOPED_TRACE(consumer);

      Connection connection;
      connection
        .Query(
          "SET threads=1; SET disabled_optimizers='compressed_materialization'")
        ->ThrowIfError();
      sdb::test::BeginStatement(*connection.context);
      std::unique_ptr<LogicalOperator> plan =
        std::make_unique<LogicalCrossProduct>(
          std::make_unique<LogicalColumnDataGet>(
            TableIndex(1001), std::vector<LogicalType>{LogicalType::BIGINT},
            BigIntRange(2, combined ? 1 : 0)),
          std::make_unique<LogicalColumnDataGet>(
            TableIndex(1002), std::vector<LogicalType>{LogicalType::BIGINT},
            BigIntRange(2, 0, 10)));
      plan->ResolveOperatorTypes();
      if (consumer == 2) {
        plan = OrderValues(std::move(plan));
      }
      if (consumer != 0) {
        auto limit = std::make_unique<LogicalLimit>(
          BoundLimitNode::ConstantValue(2), BoundLimitNode());
        limit->children.push_back(std::move(plan));
        plan = std::move(limit);
        plan->ResolveOperatorTypes();
      }
      auto exported =
        LogicalPlanSQLExporter::Export(*connection.context, *plan);
      bool sensitive = combined && consumer == 1;
      if (sensitive) {
        ASSERT_TRUE(exported.HasError());
        ASSERT_TRUE(*exported.GetIssues()[0].construct ==
                    LogicalPlanVerificationConstructIdentity::ExportFeature(
                      "chunk_consumer_evaluation"));
      } else {
        ASSERT_TRUE(exported.IsSuccess());
      }
      connection.Query("SET SESSION enable_optimizer=false")->ThrowIfError();
      auto native = connection.Query(
        std::make_unique<LogicalPlanStatement>(std::move(plan)));
      native->ThrowIfError();
      ASSERT_TRUE(native->RowCount() == (consumer == 0 ? 4 : 2));
      if (sensitive) {
        test::CheckColumn(*native, 0, {0, 0});
        test::CheckColumn(*native, 1, {10, 11});
      }
      connection.Query("SET SESSION enable_optimizer=true")->ThrowIfError();
      if (!sensitive) {
        auto generated =
          connection.Query(exported.GetValue().query->ToString());
        auto statement = std::make_unique<SelectStatement>();
        statement->node = std::move(exported.GetValue().query);
        auto ast = connection.Query(std::move(statement));
        generated->ThrowIfError();
        ast->ThrowIfError();
        ASSERT_TRUE(generated->GetTypes() == native->GetTypes());
        ASSERT_TRUE(ast->GetTypes() == native->GetTypes());
        ASSERT_TRUE(SQLExportRows(*generated, consumer != 0) ==
                    SQLExportRows(*native, consumer != 0));
        ASSERT_TRUE(SQLExportRows(*ast, consumer != 0) ==
                    SQLExportRows(*native, consumer != 0));
      }
      connection.Rollback();
    }
  }
}

}  // namespace duckdb::plan_test
