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

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/types/value.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/function/scalar_function.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/session/connection.hpp"
#include "server/session/prepared_statement.hpp"
#include "server/session/prepared_statement_data.hpp"
#include "server/session/result/query_result.hpp"
#include "server/session/result/query_result_stream.hpp"
#include "tests/server/test_functions.hpp"

namespace duckdb {
namespace {

Value Single(std::unique_ptr<QueryResult> result) {
  result->Complete();
  result->ThrowIfError();
  EXPECT_EQ(result->RowCount(), 1);
  EXPECT_EQ(result->ColumnCount(), 1);
  return result->Collection().GetValue(0, 0);
}

TEST(PreparedHandleTest, ParameterTypesAndProjectionMetadata) {
  Connection con;
  con.Query("CREATE TEMP TABLE numbers(i TINYINT)")->ThrowIfError();
  con.Query("INSERT INTO numbers VALUES (11), (12), (13)")->ThrowIfError();
  constexpr std::string_view kSelect =
    "SELECT count(*) FROM numbers WHERE i = $1";
  EXPECT_EQ(Single(con.Query(kSelect, int8_t{12})), Value::BIGINT(1));
  EXPECT_EQ(Single(con.Query(kSelect, int16_t{12})), Value::BIGINT(1));
  EXPECT_EQ(Single(con.Query(kSelect, int32_t{12})), Value::BIGINT(1));
  EXPECT_EQ(Single(con.Query(kSelect, int64_t{12})), Value::BIGINT(1));
  EXPECT_EQ(Single(con.Query("SELECT count(*) FROM numbers WHERE i>$1 AND i<$2",
                             10, 13)),
            Value::BIGINT(2));
  EXPECT_EQ(Single(con.Query(
              "SELECT count(*) FROM (VALUES (NULL), ('test')) t(s) WHERE s=$1",
              "test")),
            Value::BIGINT(1));
  constexpr std::string_view kProjection = "SELECT i FROM numbers WHERE i = $1";
  auto select = con.Prepare(kProjection);
  ASSERT_FALSE(select->HasError()) << select->GetError();
  EXPECT_EQ(select->GetQuery(), kProjection);
  EXPECT_EQ(select->GetStatementType(), StatementType::SELECT_STATEMENT);
  EXPECT_EQ(select->GetNamedParameterMap().size(), 1);
  ASSERT_EQ(select->ColumnCount(), 1);
  EXPECT_EQ(select->GetTypes()[0], LogicalType::TINYINT);
  EXPECT_EQ(select->GetNames()[0], "i");
  EXPECT_EQ(Single(select->Execute({Value::INTEGER(12)})), Value::TINYINT(12));
}

TEST(PreparedHandleTest, ResolveUnknownParametersForEachExecution) {
  Connection con;
  auto prepared = con.Prepare("SELECT ? AS v");
  ASSERT_FALSE(prepared->HasError()) << prepared->GetError();
  for (const auto& value : {Value::INTEGER(42), Value{"hello"}}) {
    auto schema = prepared->Describe({value});
    ASSERT_EQ(schema->names.size(), 1);
    EXPECT_EQ(schema->names[0], "v");
    EXPECT_EQ(schema->types[0], value.type());
    EXPECT_EQ(Single(prepared->Execute({value})), value);
    EXPECT_EQ(Single(prepared->Submit({value})), value);
  }
  EXPECT_TRUE(con.Query("SELECT ?")->HasError());
}

TEST(PreparedHandleTest, HandleFollowsItsConnection) {
  std::unique_ptr<PreparedStatement> prepared;
  {
    Connection con;
    prepared = con.Prepare("SELECT $1::integer + $2::integer");
    ASSERT_FALSE(prepared->HasError()) << prepared->GetError();
    EXPECT_TRUE(
      sdb::ConnectionContext::IsPreparedStatementHandle(prepared->GetName()));
    EXPECT_TRUE(prepared->IsCurrent());
    EXPECT_EQ(Single(prepared->Execute({Value::INTEGER(3), Value::INTEGER(5)})),
              Value::INTEGER(8));
    auto other = con.Prepare("SELECT 42");
    ASSERT_FALSE(other->HasError()) << other->GetError();
    EXPECT_NE(prepared->GetName(), other->GetName());
    other.reset();
    EXPECT_EQ(Single(prepared->Execute({Value::INTEGER(4), Value::INTEGER(5)})),
              Value::INTEGER(9));
  }
  EXPECT_FALSE(prepared->IsCurrent());
  for (int i = 0; i < 2; ++i) {
    auto result = prepared->Execute({Value::INTEGER(1), Value::INTEGER(2)});
    ASSERT_TRUE(result->HasError());
    EXPECT_TRUE(result->GetError().contains("connection was closed"));
  }
}

TEST(PreparedHandleTest, EmptyMalformedAndMismatchedParameters) {
  Connection con;
  for (const auto* sql : {"", "SELEC $1", "SELECT $1; SELECT $2;"}) {
    auto invalid = con.Prepare(sql);
    ASSERT_TRUE(invalid->HasError()) << sql;
    EXPECT_TRUE(invalid->Execute({Value::INTEGER(12)})->HasError());
    EXPECT_TRUE(invalid->Submit({})->HasError());
  }
  EXPECT_TRUE(con.Submit("")->HasError());
  EXPECT_TRUE(con.Query("SELECT $1, $2", 1)->HasError());
  EXPECT_TRUE(con.Query("SELECT $1, $2", 1, 2, 3)->HasError());
  for (const auto* sql :
       {"SELECT ?::int, ?::varchar", "SELECT $1::int, $2::varchar",
        "SELECT $2::varchar, $1::int, $1::int"}) {
    auto valid = con.Prepare(sql);
    ASSERT_FALSE(valid->HasError()) << valid->GetError();
    EXPECT_EQ(valid->GetNamedParameterMap().size(), 2);
    LogicalType type;
    ASSERT_TRUE(valid->TryGetParameterType("1", type));
    EXPECT_EQ(type, LogicalType::INTEGER);
    ASSERT_TRUE(valid->TryGetParameterType("2", type));
    EXPECT_EQ(type, LogicalType::VARCHAR);
    EXPECT_FALSE(valid->TryGetParameterType("3", type));
    EXPECT_TRUE(valid->Execute({Value::INTEGER(1)})->HasError());
    EXPECT_TRUE(
      valid->Execute({Value::INTEGER(1), Value{"x"}, Value{"y"}})->HasError());
    valid->Execute({Value::INTEGER(1), Value{"x"}})->ThrowIfError();
  }
}

TEST(PreparedHandleTest, DateAndBinaryParametersRoundTrip) {
  Connection con;
  con.Query("CREATE TEMP TABLE payload(b BYTEA, d DATE)")->ThrowIfError();
  auto insert = con.Prepare("INSERT INTO payload VALUES (?::BYTEA, ?)");
  ASSERT_FALSE(insert->HasError()) << insert->GetError();
  const auto blob = Value::BLOB_RAW(std::string{"a\0b\xff", 4});
  const auto date = Single(con.Query("SELECT DATE '1992-01-03'"));
  insert->Execute({blob, date})->ThrowIfError();
  auto row = con.Query("SELECT octet_length(b), b, d FROM payload");
  row->ThrowIfError();
  EXPECT_EQ(row->Collection().GetValue(0, 0).GetValue<int64_t>(), 4);
  EXPECT_EQ(row->Collection().GetValue(1, 0), blob);
  EXPECT_EQ(row->Collection().GetValue(2, 0), date);
}

TEST(PreparedHandleTest,
     SubmitParametersRecoverAfterCatalogAndConversionErrors) {
  Connection con;
  identifier_map_t<BoundParameterData> values;
  values.emplace(Identifier{"1"}, BoundParameterData{Value::INTEGER(12)});
  const auto query = [&] {
    return con.Submit("SELECT count(*) FROM pending_values WHERE i=$1",
                      {.statement_args = values});
  };
  auto missing = query();
  missing->Complete();
  EXPECT_TRUE(missing->HasError());
  con.Query("CREATE TEMP TABLE pending_values AS SELECT 12 AS i")
    ->ThrowIfError();
  EXPECT_EQ(Single(query()), Value::BIGINT(1));
  values.at("1") = BoundParameterData{Value{"wrong"}};
  auto mismatch = query();
  mismatch->Complete();
  EXPECT_TRUE(mismatch->HasError());
  values.at("1") = BoundParameterData{Value::INTEGER(12)};
  con.Submit("BEGIN")->ThrowIfError();
  for (int i = 0; i < 3; ++i) {
    EXPECT_EQ(Single(query()), Value::BIGINT(1));
  }
  con.Submit("COMMIT")->ThrowIfError();
}

auto BindOne(Connection& con, std::string_view sql) {
  auto statements = con.ExtractStatements(sql);
  return con.context->BindStatement(std::move(statements.at(0)));
}

TEST(PreparedHandleTest, BindReportsSchemaWithoutExecuting) {
  Connection con;
  con.Query("CREATE TEMP TABLE bind_source(i integer, s varchar)")
    ->ThrowIfError();
  auto schema = BindOne(con, "SELECT i, s FROM bind_source WHERE i=$1");
  ASSERT_EQ(schema->names.size(), 2);
  EXPECT_EQ(schema->names[0], "i");
  EXPECT_EQ(schema->names[1], "s");
  EXPECT_EQ(schema->types[0], LogicalType::INTEGER);
  EXPECT_EQ(schema->types[1], LogicalType::VARCHAR);
  auto insert = BindOne(con, "INSERT INTO bind_source VALUES (1, 'x')");
  EXPECT_EQ(insert->statement_type, StatementType::INSERT_STATEMENT);
  EXPECT_EQ(Single(con.Query("SELECT count(*) FROM bind_source")),
            Value::BIGINT(0));

  for (const auto* sql :
       {"SELECT * FROM absent_table", "SELECT absent_column FROM bind_source",
        "SELECT absent_fn(i) FROM bind_source",
        "SELECT i FROM bind_source GROUP BY absent_column",
        "INSERT INTO bind_source VALUES (1,2,3)",
        "SELECT sum(i) OVER (ORDER BY absent_column) FROM bind_source"}) {
    EXPECT_THROW(BindOne(con, sql), std::exception) << sql;
    EXPECT_EQ(Single(con.Query("SELECT 1")), Value::INTEGER(1));
  }
  con.BeginTransaction();
  con.Query("INSERT INTO bind_source VALUES (99, 'added')")->ThrowIfError();
  BindOne(con, "SELECT 1");
  EXPECT_EQ(Single(con.Query("SELECT count(*) FROM bind_source")),
            Value::BIGINT(1));
  con.Rollback();
  EXPECT_EQ(Single(con.Query("SELECT count(*) FROM bind_source")),
            Value::BIGINT(0));
}

TEST(PreparedHandleTest, BindingDuringStreamingPreservesAllRows) {
  Connection con;
  con.Query("SET max_streaming_buffer_size = '1KB'")->ThrowIfError();
  for (const bool fail : {false, true}) {
    QueryResultStream stream{con.Submit("SELECT i FROM range_st(50000) t(i)")};
    auto first = stream.Fetch();
    ASSERT_TRUE(first);
    auto count = first->size();
    ASSERT_LT(count, 50000);
    if (fail) {
      EXPECT_THROW(BindOne(con, "SELECT * FROM absent_table"), std::exception);
    } else {
      auto schema = BindOne(con, "SELECT 1");
      EXPECT_EQ(schema->types[0], LogicalType::INTEGER);
    }
    while (auto chunk = stream.Fetch()) {
      EXPECT_EQ(chunk->GetValue(0, 0), Value::BIGINT(count));
      count += chunk->size();
    }
    EXPECT_FALSE(stream.HasError()) << stream.GetError();
    EXPECT_EQ(count, 50000);
  }
}

TEST(PreparedHandleTest, RegistrationFollowsTheHandleLifetime) {
  Connection con;
  const auto listed = [&] {
    return Single(con.Query("SELECT count(*) FROM sdb_prepared_statements()"));
  };
  EXPECT_EQ(listed(), Value::BIGINT(0));
  auto prepared = con.Prepare("SELECT $1::integer");
  ASSERT_FALSE(prepared->HasError()) << prepared->GetError();
  EXPECT_EQ(listed(), Value::BIGINT(1));
  EXPECT_EQ(
    Single(con.Query("SELECT name FROM sdb_prepared_statements()")).ToString(),
    prepared->GetName());
  EXPECT_EQ(Single(prepared->Execute({Value::INTEGER(42)})),
            Value::INTEGER(42));
  prepared.reset();
  EXPECT_EQ(listed(), Value::BIGINT(0));
}

TEST(PreparedHandleTest, PreparedDropAppliesToATableCreatedLater) {
  Connection reader;
  Connection writer;
  auto drop = reader.Prepare("DROP TABLE IF EXISTS externally_changed");
  ASSERT_FALSE(drop->HasError()) << drop->GetError();
  writer.Query("CREATE TABLE externally_changed(s VARCHAR)")->ThrowIfError();
  absl::Cleanup cleanup = [&] {
    writer.Query("DROP TABLE IF EXISTS externally_changed")->ThrowIfError();
  };
  drop->Execute({})->ThrowIfError();
  EXPECT_TRUE(writer.Query("SELECT * FROM externally_changed")->HasError());
}

TEST(PreparedHandleTest, InsertReturningWithBoundArguments) {
  Connection con;
  con.Query("CREATE TEMP TABLE effects(v VARCHAR)")->ThrowIfError();
  con.Query("INSERT INTO effects VALUES ($1)", "bound_1")->ThrowIfError();
  EXPECT_EQ(
    Single(con.Query("INSERT INTO effects VALUES ($1) RETURNING *", "bound_2")),
    Value{"bound_2"});
  EXPECT_EQ(
    Single(con.Query("SELECT string_agg(v, ',' ORDER BY v) FROM effects")),
    Value{"bound_1,bound_2"});
}

TEST(PreparedHandleTest, RepeatingExplainAnalyzeShowsOnlyTheQuery) {
  Connection con;
  con.Query("SET explain_output_format='CLI'")->ThrowIfError();
  auto explain = con.Prepare("EXPLAIN ANALYZE SELECT 42");
  ASSERT_FALSE(explain->HasError()) << explain->GetError();
  for (int i = 0; i < 2; ++i) {
    auto result = explain->Execute({});
    result->ThrowIfError();
    ASSERT_EQ(result->ColumnCount(), 2);
    ASSERT_EQ(result->RowCount(), 1);
    const auto plan = result->Collection().GetValue(1, 0).ToString();
    EXPECT_TRUE(plan.contains("Total Time")) << plan;
    EXPECT_FALSE(plan.contains("EXECUTE")) << plan;
    EXPECT_FALSE(plan.contains("EXPLAIN_ANALYZE")) << plan;
  }
  EXPECT_EQ(Single(con.Query("SELECT 42")), Value::INTEGER(42));
}

TEST(PreparedHandleTest, ExtractPlanReportsTheNestedCommandType) {
  Connection con;
  con.Query("PREPARE nested_command AS SELECT 4 AS i")->ThrowIfError();
  auto plan = con.context->ExtractPlan("EXECUTE nested_command");
  ASSERT_EQ(plan->type, LogicalOperatorType::LOGICAL_EXECUTE);
  ASSERT_EQ(plan->types.size(), 1);
  EXPECT_EQ(plan->types[0], LogicalType::INTEGER);
}

void RegisterUnsafeIdentity(BuiltinFunctions& loader) {
  ScalarFunction identity{
    "unsafe_prepared_identity",
    {LogicalType::INTEGER},
    LogicalType::INTEGER,
    [](DataChunk& args, ExpressionState&, Vector& result) {
      result.Reference(args.data[0]);
    }};
  identity.SetParallelUnsafe(true);
  loader.AddFunction(std::move(identity));
}

SDB_TEST_FUNCTIONS kPreparedFunctions{"unsafe prepared identity",
                                      &RegisterUnsafeIdentity};

TEST(PreparedHandleTest, ReturningAndUsingKeyRetainBoundFunctionProperties) {
  Connection con;
  con.Query("CREATE SCHEMA prepared_props")->ThrowIfError();
  absl::Cleanup cleanup = [&] {
    con.Query("DROP SCHEMA prepared_props CASCADE")->ThrowIfError();
  };
  con.Query("CREATE TABLE prepared_props.plain(i INTEGER)")->ThrowIfError();
  con.Query("CREATE TABLE prepared_props.triggered(i INTEGER)")->ThrowIfError();
  con.Query("CREATE TABLE prepared_props.fired(i INTEGER)")->ThrowIfError();
  con
    .Query(
      "CREATE TRIGGER fire BEFORE INSERT ON prepared_props.triggered FOR EACH "
      "STATEMENT "
      "INSERT INTO prepared_props.fired VALUES (1)")
    ->ThrowIfError();
  for (const auto* table : {"plain", "triggered"}) {
    auto insert = con.Prepare(
      absl::StrCat("INSERT INTO prepared_props.", table,
                   " VALUES (1) RETURNING unsafe_prepared_identity(i)"));
    ASSERT_FALSE(insert->HasError()) << insert->GetError();
    EXPECT_TRUE(insert->GetStatementProperties().parallel_unsafe);
  }
  con.Query("SET VARIABLE keyed=1")->ThrowIfError();
  auto keyed = con.Prepare(
    "WITH RECURSIVE t(k,v) USING KEY (k, max(unsafe_prepared_identity(v) + "
    "getvariable('keyed')) AS v) AS (SELECT 1,0 UNION SELECT k,v+1 FROM t "
    "WHERE v<3) SELECT k FROM t");
  ASSERT_FALSE(keyed->HasError()) << keyed->GetError();
  EXPECT_TRUE(keyed->GetStatementProperties().parallel_unsafe);
  EXPECT_TRUE(keyed->GetStatementProperties().always_require_rebind);
}

}  // namespace
}  // namespace duckdb
