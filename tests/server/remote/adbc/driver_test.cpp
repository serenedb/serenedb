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
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <cstdlib>
#include <filesystem>
#include <memory>
#include <string>
#include <string_view>

#include "server/remote/adbc/driver.hpp"
#include "server/session/connection.hpp"
#include "server/session/result/query_result.hpp"

namespace sdb::remote {
namespace {

std::string Fixture(std::string_view file) {
  return (std::filesystem::read_symlink("/proc/self/exe").parent_path() / file)
    .string();
}

class AdbcDriverTest : public testing::Test {
 protected:
  auto Query(std::string_view server, std::string_view query) {
    return connection.Query(
      absl::StrCat("SELECT count(*), min(id), max(id) FROM adbc_query('",
                   server, "', '", query, "')"));
  }

  auto Query(std::string_view driver, std::string_view query,
             std::string_view rest) {
    return Query(absl::StrCat("driver=", Fixture(driver), rest), query);
  }

  duckdb::Connection connection;
};

TEST_F(AdbcDriverTest, QueryReadsTheStreamOfAnAdbc100Driver) {
  auto result = Query("libadbc_driver_sdbtest.so", "5000", "");
  ASSERT_FALSE(result->HasError()) << result->GetError();
  const auto& rows = result->Collection();
  EXPECT_EQ(rows.GetValue(0, 0).GetValue<int64_t>(), 5000);
  EXPECT_EQ(rows.GetValue(1, 0).GetValue<int64_t>(), 0);
  EXPECT_EQ(rows.GetValue(2, 0).GetValue<int64_t>(), 4999);
  auto loaded = connection.Query(
    "SELECT version FROM sdb_loaded_drivers() "
    "WHERE driver_name = 'adbc_sdbtest'");
  ASSERT_FALSE(loaded->HasError()) << loaded->GetError();
  EXPECT_EQ(loaded->Collection().GetValue(0, 0).ToString(), "ADBC 1.0.0");
}

TEST_F(AdbcDriverTest, DriverErrorsNameTheStep) {
  auto result = Query("libadbc_driver_sdbtest.so", "all of them", "");
  ASSERT_TRUE(result->HasError());
  EXPECT_TRUE(absl::StrContains(
    result->GetError(),
    "the ADBC driver could not prepare the query: the test driver takes a "
    "row count as its query"))
    << result->GetError();
  result = Query("libadbc_driver_sdbtest.so", "1", " uri=somewhere");
  ASSERT_TRUE(result->HasError());
  EXPECT_TRUE(absl::StrContains(
    result->GetError(),
    "the ADBC driver could not set the option uri: the test driver takes "
    "only a numeric offset"))
    << result->GetError();
}

TEST_F(AdbcDriverTest, RejectsALibraryThatIsNoAdbcDriver) {
  auto result = Query("libsdb_test_driver_v1.so", "1", "");
  ASSERT_TRUE(result->HasError());
  EXPECT_TRUE(absl::StrContains(
    result->GetError(),
    "it exports neither AdbcSdbTestDriverV1Init nor AdbcDriverInit, so it "
    "is not an ADBC driver"))
    << result->GetError();
}

TEST_F(AdbcDriverTest, UriSchemeNamesTheDriver) {
  const auto directory =
    std::filesystem::read_symlink("/proc/self/exe").parent_path().string();
  ASSERT_EQ(setenv("ADBC_DRIVER_PATH", directory.c_str(), 1), 0);
  const absl::Cleanup unset = [] { unsetenv("ADBC_DRIVER_PATH"); };
  auto result = Query("uri=sdbtest:7", "3");
  ASSERT_TRUE(result->HasError());
  EXPECT_TRUE(absl::StrContains(
    result->GetError(),
    "the ADBC driver could not set the option uri: the test driver takes "
    "only a numeric offset"))
    << result->GetError();
  result = Query("driver=sdbtest", "3");
  ASSERT_FALSE(result->HasError()) << result->GetError();
  EXPECT_EQ(result->Collection().GetValue(0, 0).GetValue<int64_t>(), 3);
}

TEST_F(AdbcDriverTest, NamedEntrypointIsTheOnlyOneTried) {
  auto result =
    Query("libadbc_driver_sdbtest.so", "1", " entrypoint=NoSuchEntryPoint");
  ASSERT_TRUE(result->HasError());
  EXPECT_TRUE(absl::StrContains(
    result->GetError(), "it does not export the entry point NoSuchEntryPoint"))
    << result->GetError();
}

TEST_F(AdbcDriverTest, EntrypointFollowsTheLibraryName) {
  EXPECT_EQ(AdbcEntrypoint("libadbc_driver_sqlite.so"), "AdbcDriverSqliteInit");
  EXPECT_EQ(AdbcEntrypoint("/opt/adbc/libadbc_driver_sqlite.so.2.0.0"),
            "AdbcDriverSqliteInit");
  EXPECT_EQ(AdbcEntrypoint("adbc_driver_flightsql.dylib"),
            "AdbcDriverFlightsqlInit");
  EXPECT_EQ(AdbcEntrypoint("libproprietary_driver.so"),
            "AdbcProprietaryDriverInit");
  EXPECT_EQ(AdbcEntrypoint("libduckdb.so"), "AdbcDuckdbInit");
}

}  // namespace
}  // namespace sdb::remote
