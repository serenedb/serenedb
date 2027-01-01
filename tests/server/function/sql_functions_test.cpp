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

#include "server/app/engine.hpp"
#include "server/catalog/builtin.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar_function.hpp"
#include "server/session/connection.hpp"
#include "server/session/result/query_result.hpp"
#include "server/session/result/query_result_stream.hpp"

namespace {

void Answer(duckdb::DataChunk& args, duckdb::ExpressionState&,
            duckdb::Vector& result) {
  auto out = duckdb::FlatVector::Writer<int32_t>(result, args.size());
  for (duckdb::idx_t i = 0; i < args.size(); ++i) {
    out.WriteValue(42);
  }
}

void RegisterAnswer(duckdb::BuiltinFunctions& loader) {
  loader.AddFunction(
    duckdb::ScalarFunction{duckdb::Identifier{"sdb_registered_answer"},
                           {},
                           duckdb::LogicalType::INTEGER,
                           Answer});
}

SDB_SQL_FUNCTIONS kAnswer{"registered answer", &RegisterAnswer};

TEST(SqlFunctions, ARegisteredModuleAddsItsFunctionsAtStartup) {
  duckdb::Connection con;
  auto result = con.Query("SELECT sdb_registered_answer()");
  ASSERT_FALSE(result->HasError()) << result->GetError();
  EXPECT_EQ(result->Collection().GetValue(0, 0).GetValue<int32_t>(), 42);
}

TEST(SqlFunctions, ARepeatedSignatureIsRefused) {
  sdb::catalog::Builtins builtins;
  duckdb::BuiltinFunctions loader{builtins};
  RegisterAnswer(loader);
  EXPECT_THROW(RegisterAnswer(loader), irs::SqlException);
}

TEST(SqlFunctions, ARepeatedCastIsRefused) {
  duckdb::CastFunctionSet casts;
  const auto text = duckdb::LogicalType::VARCHAR;
  const auto own =
    duckdb::LogicalType{duckdb::LogicalTypeId::INTEGER}.WithOid(1, "own");
  casts.RegisterCastFunction(text, own, duckdb::DefaultCasts::NopCast);
  EXPECT_THROW(
    casts.RegisterCastFunction(text, own, duckdb::DefaultCasts::NopCast),
    irs::SqlException);
}

}  // namespace
