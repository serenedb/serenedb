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

#include <exception>
#include <string>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/planner/body_error.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

TEST(BodyErrorTest, AnErrorThatOthersHoldGetsNoLines) {
  const auto held = irs::MakeSqlError(SQL_ERROR_DATA(
    ERR_CODE(ERRCODE_CONNECTION_FAILURE), ERR_MSG("could not get a token")));
  const auto context = [&]() -> std::string {
    try {
      duckdb::InBody({"view", "outer"}, [&] {
        duckdb::InBody({"view", "inner"},
                       [&] { std::rethrow_exception(held); });
      });
    } catch (const irs::SqlError& error) {
      EXPECT_EQ(ERRCODE_CONNECTION_FAILURE, error.Code());
      return error.Error().context;
    }
    return "no error";
  };
  EXPECT_EQ("view \"inner\"\nview \"outer\"", context());
  EXPECT_EQ("view \"inner\"\nview \"outer\"", context());
}

}  // namespace
