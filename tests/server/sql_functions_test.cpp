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

#include <cstdint>
#include <iresearch/duckdb.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/scalar_function.hpp>
#include <iresearch/runtime/runtime.hpp>

#include "query/server_engine.h"

namespace {

void Answer(duckdb::DataChunk& args, duckdb::ExpressionState&,
            duckdb::Vector& result) {
  auto out = duckdb::FlatVector::Writer<int32_t>(result, args.size());
  for (duckdb::idx_t i = 0; i < args.size(); ++i) {
    out.WriteValue(42);
  }
}

void RegisterAnswer(duckdb::DatabaseInstance& db) {
  duckdb::BuiltinFunctions loader{db};
  loader.AddFunction(
    duckdb::ScalarFunction{duckdb::Identifier{"sdb_registered_answer"},
                           {},
                           duckdb::LogicalType::INTEGER,
                           Answer});
}

SDB_SQL_FUNCTIONS kAnswer{"registered answer", &RegisterAnswer};

TEST(SqlFunctions, ARegisteredModuleAddsItsFunctionsAtStartup) {
  auto con = irs::Runtime::Get().CreateConnection();
  auto result = con->Query("SELECT sdb_registered_answer()");
  ASSERT_FALSE(result->HasError()) << result->GetError();
  EXPECT_EQ(result->Collection().GetValue(0, 0).GetValue<int32_t>(), 42);
}

TEST(SqlFunctions, ARepeatedSignatureIsRefused) {
  auto& db = irs::Runtime::Get().Db();
  EXPECT_THROW(RegisterAnswer(db), duckdb::Exception);
  duckdb::BuiltinFunctions loader{db};
  EXPECT_THROW(loader.AddFunctionOverload(duckdb::ScalarFunction{
                 duckdb::Identifier{"sdb_registered_answer"},
                 {},
                 duckdb::LogicalType::INTEGER,
                 Answer}),
               duckdb::Exception);
}

TEST(SqlFunctions, ARepeatedCastIsRefused) {
  duckdb::CastFunctionSet casts;
  const auto text = duckdb::LogicalType::VARCHAR;
  const auto own =
    duckdb::LogicalType{duckdb::LogicalTypeId::INTEGER}.WithAlias("own");
  casts.RegisterCastFunction(text, own, duckdb::DefaultCasts::NopCast);
  EXPECT_THROW(
    casts.RegisterCastFunction(text, own, duckdb::DefaultCasts::NopCast),
    duckdb::Exception);
}

}  // namespace
