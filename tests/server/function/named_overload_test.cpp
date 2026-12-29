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

#include <gtest/gtest.h>

#include <utility>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/set.hpp"
#include "server/function/spatial/types.hpp"
#include "server/session/connection.hpp"
#include "server/session/prepared_statement.hpp"
#include "server/session/result/query_result.hpp"
#include "tests/server/test_functions.hpp"

namespace duckdb {
namespace {

LogicalType PairType() {
  return LogicalType::STRUCT(
    {{"a", LogicalType::INTEGER}, {"b", LogicalType::VARCHAR}});
}

void Pair(DataChunk& args, ExpressionState&, Vector& result) {
  result.Reference(Value::STRUCT({{"a", Value::INTEGER(1)}, {"b", Value{"x"}}}),
                   count_t(args.size()));
}

template<int Id>
void Identify(DataChunk& args, ExpressionState&, Vector& result) {
  result.Reference(Value::INTEGER(Id), count_t(args.size()));
}

void NullDecimal(DataChunk& args, ExpressionState&, Vector& result) {
  result.Reference(Value{LogicalType::DECIMAL(18, 3)}, count_t(args.size()));
}

void RegisterNamedOverloads(BuiltinFunctions& loader) {
  loader.AddFunction(ScalarFunction{"return_decimal",
                                    {LogicalType::INTEGER},
                                    LogicalType::DECIMAL(18, 3),
                                    NullDecimal});
  ScalarFunction record{"return_record", {}, PairType(), Pair};
  record.GetSignature().SetRecordResult();
  loader.AddFunction(std::move(record));
  loader.AddFunction(ScalarFunction{"return_struct", {}, PairType(), Pair});
  loader.AddFunction(ScalarFunction{
    "text_only", {LogicalType::VARCHAR}, LogicalType::INTEGER, Identify<1>});
  ScalarFunctionSet named{"identify_json"};
  named.AddFunction(
    ScalarFunction{{LogicalType::VARCHAR}, LogicalType::INTEGER, Identify<1>});
  named.AddFunction(
    ScalarFunction{{LogicalType::JSON()}, LogicalType::INTEGER, Identify<2>});
  loader.AddFunction(std::move(named));
  for (const auto* name : {"identify_point", "identify_point_or_number"}) {
    ScalarFunctionSet functions{name};
    functions.AddFunction(ScalarFunction{
      {LogicalType::VARCHAR}, LogicalType::INTEGER, Identify<1>});
    ScalarFunction point{
      {GeoTypes::POINT_2D()}, LogicalType::INTEGER, Identify<2>};
    point.GetSignature().SetTypeScoped();
    functions.AddFunction(std::move(point));
    loader.AddFunction(std::move(functions));
  }
  loader.AddFunction(ScalarFunction{"identify_point_or_number",
                                    {LogicalType::INTEGER},
                                    LogicalType::INTEGER,
                                    Identify<3>});
}

SDB_TEST_FUNCTIONS kNamedOverloads{"named overloads", &RegisterNamedOverloads};

TEST(NamedOverloadTest, DecimalSurvivesNullFolding) {
  Connection con;
  auto result = con.Query("SELECT return_decimal(NULL)");
  result->ThrowIfError();
  EXPECT_EQ(result->GetTypes()[0], LogicalType::DECIMAL(18, 3));
  EXPECT_TRUE(result->Collection().GetValue(0, 0).IsNull());
}

TEST(NamedOverloadTest, RecordFieldsExpandOnlyInFrom) {
  Connection con;
  auto result = con.Query("SELECT * FROM return_record()");
  result->ThrowIfError();
  ASSERT_EQ(result->ColumnCount(), 2);
  EXPECT_EQ(result->ColumnName(0), "a");
  EXPECT_EQ(result->ColumnName(1), "b");
  EXPECT_EQ(result->Collection().GetValue(0, 0), Value::INTEGER(1));
  EXPECT_EQ(result->Collection().GetValue(1, 0), Value{"x"});
  for (const auto* sql :
       {"SELECT return_record()", "SELECT * FROM return_struct()",
        "SELECT * FROM struct_pack(a := 1, b := 'x')"}) {
    auto single = con.Query(sql);
    single->ThrowIfError();
    ASSERT_EQ(single->ColumnCount(), 1);
    EXPECT_EQ(single->GetTypes()[0], PairType());
  }
}

TEST(NamedOverloadTest, AliasWinsOverBaseAndCanFallBackToBase) {
  Connection con;
  auto result = con.Query(
    "SELECT identify_json('1'::JSON), identify_json('1'::VARCHAR), "
    "text_only('1'::JSON)");
  result->ThrowIfError();
  EXPECT_EQ(result->Collection().GetValue(0, 0), Value::INTEGER(2));
  EXPECT_EQ(result->Collection().GetValue(1, 0), Value::INTEGER(1));
  EXPECT_EQ(result->Collection().GetValue(2, 0), Value::INTEGER(1));
}

TEST(NamedOverloadTest, ScopedCallsNeedTheNamedArgument) {
  Connection con;
  auto result = con.Query(
    "SELECT identify_point({'x': 1, 'y': 2}::POINT_2D), identify_point('x'), "
    "identify_point(NULL)");
  result->ThrowIfError();
  EXPECT_EQ(result->Collection().GetValue(0, 0), Value::INTEGER(2));
  EXPECT_EQ(result->Collection().GetValue(1, 0), Value::INTEGER(1));
  EXPECT_TRUE(result->Collection().GetValue(2, 0).IsNull());
  EXPECT_EQ(result->GetTypes()[2], LogicalType::INTEGER);
  auto prepared = con.Prepare("SELECT identify_point($1)");
  ASSERT_FALSE(prepared->HasError()) << prepared->GetError();
  LogicalType parameter;
  ASSERT_TRUE(prepared->TryGetParameterType("1", parameter));
  EXPECT_EQ(parameter, LogicalType::VARCHAR);
  auto error = con.Query("SELECT identify_point(1)");
  ASSERT_TRUE(error->HasError());
  EXPECT_FALSE(error->GetError().contains("POINT_2D"));
  auto added = con.Query(
    "SELECT identify_point_or_number(1), identify_point_or_number({'x': 1, "
    "'y': 2}::POINT_2D), identify_point_or_number('x')");
  added->ThrowIfError();
  EXPECT_EQ(added->Collection().GetValue(0, 0), Value::INTEGER(3));
  EXPECT_EQ(added->Collection().GetValue(1, 0), Value::INTEGER(2));
  EXPECT_EQ(added->Collection().GetValue(2, 0), Value::INTEGER(1));
}

}  // namespace
}  // namespace duckdb
